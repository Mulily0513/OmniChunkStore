/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
#pragma once

#include "transport/rdma/memory_pool.h"
#include "transport/rdma/split_frame.h"
#include "transport/rdma/types.h"
#include "transport/rpc/rpc_controller.h"

#include <google/protobuf/message.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#include <spdk/log.h>

#include <cmath>
#include <cstring>
#include <numeric>
#include <memory>
#include <vector>

namespace msg {
namespace rdma {

class transport_data {

private:

    using rdma_read_tag_type = uint8_t;

    static constexpr uint8_t _inline_tag{1};
    static constexpr uint8_t _no_inline_tag{0};
    static constexpr size_t _rdma_read_tag_length{sizeof(rdma_read_tag_type)};
    static constexpr rdma_read_tag_type _un_complete_tag{0b10101010};   // 170
    static constexpr rdma_read_tag_type _complete_tag{0b01010101};      // 85

public:

    using correlation_index_type = uint32_t;

    struct remote_info {
        uint32_t rkey;
        void* raddr;
    };

    struct inline_data {
        uint8_t is_inlined{_inline_tag};
        correlation_index_type correlation_index{0};
        uint32_t io_length{0};
    };

    static constexpr size_t inline_data_header_size{sizeof(inline_data)};

    struct metadata {
        uint8_t is_inlined{_no_inline_tag};
        correlation_index_type correlation_index{0};
        uint32_t metadata_count{1};
        uint32_t serial_no{0};
        uint32_t io_length;
        uint32_t io_count;
    };

    static constexpr size_t metadata_header_size{sizeof(metadata)}; // 24

public:

    transport_data() = delete;

    transport_data(
      const correlation_index_type correlation_index,
      const size_t serialized_size,
      std::shared_ptr<memory_pool<::ibv_send_wr>> meta_pool,
      std::shared_ptr<memory_pool<::ibv_send_wr>> data_pool)
      : _correlation_index{correlation_index}
      , _meta_pool{meta_pool}
      , _data_pool{data_pool}
      , _transport_size{serialized_size + 2 * _rdma_read_tag_length}
      , _serialized_size{serialized_size}
      , _data_chunk_size{_data_pool->element_size()}
      , _metas(0)
      , _datas(0) {
        init();
    }

    transport_data(std::shared_ptr<memory_pool<::ibv_send_wr>> data_pool)
      : _data_pool{data_pool}
      , _data_chunk_size{_data_pool->element_size()}
      , _metas(0)
      , _datas(0) {}

    void set_split_source(rpc_payload bytes, std::optional<uint32_t> native_key = std::nullopt) {
        _split_native_key = native_key;
        _split_source.emplace(std::move(bytes));
        _meta_count = 1;
        _data_count = 1;
        _is_inlined = false;
        _metas.reserve(1);
        _datas.reserve(1);
    }

    void set_split_destination(split_frame frame, std::span<const char> metadata, bool request = false) {
        _split_request = request;
        _split_destination = frame;
        _split_metadata.assign(metadata.begin(), metadata.end());
        _correlation_index = frame.correlation;
        _transport_size = frame.payload_size;
        _data_count = _split_request ? 1 : 1 + (_transport_size - 1) / _data_chunk_size;
        if (_split_request) _datas.reserve(1);
        _is_metadata_complete = true;
    }

    void set_native_read_destination(std::shared_ptr<char> bytes, uint32_t lkey) {
        _native_read_bytes = std::move(bytes);
        _native_read_sge = {reinterpret_cast<uint64_t>(_native_read_bytes.get()),
                            static_cast<uint32_t>(_transport_size), lkey};
        _data_count = 1;
    }

    transport_data(const transport_data&) = delete;

    transport_data(transport_data&&) = delete;

    transport_data& operator=(const transport_data&) = delete;

    transport_data& operator=(transport_data&&) = delete;

    ~transport_data() noexcept {
        if (_meta_pool) {
            for (auto* mr : _metas) {
                _meta_pool->put(mr);
            }
        }

        for (auto* mr : _datas) {
            _data_pool->put(mr);
        }

        SPDK_DEBUGLOG(
          msg,
          "data pool size: %lu, meta pool size: %ld\n",
          _data_pool->size(),
          _meta_pool ? _meta_pool->size() : -1);
    }

public:

    static auto read_metacount(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        auto* data = reinterpret_cast<metadata*>(ctx->data);
        return data->metadata_count;
    }

    static auto read_serial_no(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        auto* data = reinterpret_cast<metadata*>(ctx->data);
        return data->serial_no;
    }

    static bool is_inlined(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        auto* data = reinterpret_cast<inline_data*>(ctx->data);
        return static_cast<bool>(data->is_inlined);
    }

    static bool is_new(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        auto* data = reinterpret_cast<metadata*>(ctx->data);
        return data->serial_no == 0;
    }

    static status read_reply_meta(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        auto* data = reinterpret_cast<inline_data*>(ctx->data);
        if (data->is_inlined == _no_inline_tag) {
            return status::success;
        }

        auto* content = read_inlined_content(ctx);
        auto* m = reinterpret_cast<reply_meta*>(content);
        return static_cast<status>(m->reply_status);
    }

    static correlation_index_type
    read_correlation_index(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        auto* data = reinterpret_cast<inline_data*>(ctx->data);
        return data->correlation_index;
    }

    static uint32_t read_inlined_content_length(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        auto* data = reinterpret_cast<inline_data*>(ctx->data);
        return data->io_length;
    }

    static char* read_inlined_content(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        return reinterpret_cast<char*>(ctx->data) + inline_data_header_size;
    }

    static void prepare_post_receive(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        auto* h = reinterpret_cast<uint32_t*>(ctx->data);
        *h = _magic_no;
    }

    static bool is_no_content(memory_pool<::ibv_recv_wr>::net_context* ctx) noexcept {
        auto* h = reinterpret_cast<uint32_t*>(ctx->data);
        return *h == _magic_no;
    }

public:

    bool is_inlined() noexcept {
        return _is_inlined;
    }

    bool fits_pool_capacity() const noexcept {
        if (_split_source || _native_read_bytes) return true;
        return (!_meta_pool || _meta_pool->supports_payload(_meta_count, 0)) &&
            (_is_inlined || _data_pool->supports_payload(_data_count, _transport_size));
    }

    bool payload_capacity_available() const noexcept {
        return _is_inlined || _data_pool->has_payload_capacity(_transport_size);
    }

    size_t payload_blocks_required() const noexcept {
        if (_is_inlined || _split_source || _native_read_bytes || !_data_pool) return 0;
        return _data_pool->required_payload_blocks(_transport_size);
    }

    bool is_ready(bool preserve_receive_slot = false) noexcept {
        if (_split_source) {
            if (!_metas.empty()) return true;
            auto* metadata = _meta_pool->get();
            if (!metadata) return false;
            if (_split_native_key) {
                _metas.push_back(metadata);
                return true;
            }
            auto* payload = _data_pool->get(*_split_source->dma_owner, _split_source->dma_offset,
                                           _split_source->size);
            if (!payload) {
                _meta_pool->put(metadata);
                return false;
            }
            _metas.push_back(metadata);
            _datas.push_back(payload);
            return true;
        }
        if (_split_destination) return _native_read_bytes || !_datas.empty() || alloc_reply_data();
        bool is_ready{false};

        if (not _is_inlined) {
            is_ready = (_metas.size() == _meta_count) and (_datas.size() == _data_count);
        } else {
            is_ready = not _metas.empty();
        }

        if (is_ready) {
            return true;
        }

        if (not has_enough_memory(preserve_receive_slot)) {
            SPDK_DEBUGLOG(
              msg,
              "no enough memory, _data_count: %ld, _data_pool size: %ld, _meta_count: %ld, _meta_pool size: %ld\n",
              _data_count, _data_pool->size(), _meta_count,
              _meta_pool ? _meta_pool->size() : -1);
            return false;
        }

        return alloc_request_data();
    }

    [[gnu::always_inline]] size_t serilaized_size() noexcept {
        return _transport_size;
    }

    [[gnu::always_inline]] auto correlation_index() noexcept {
        return _correlation_index;
    }

    [[gnu::always_inline]] auto meatdata_capacity() noexcept {
        return _meta_count - _meta_start_offset;
    }

    [[gnu::always_inline]] auto data_capacity() noexcept {
        return _data_count - _data_start_offset;
    }

    [[gnu::always_inline]] bool is_metadata_complete() noexcept {
        return _is_metadata_complete;
    }

    size_t split_source_bytes() const noexcept { return _split_source ? _split_source->size : 0; }
    uint64_t split_read_wr_id() const noexcept { return _split_read_wr_id; }
    bool is_split_destination() const noexcept { return _split_destination.has_value(); }
    void complete_split_read() noexcept { _split_read_complete = true; }

    bool is_rdma_read_complete() noexcept {
        if (_split_destination) return _split_read_complete;
        return *_head_tag == _complete_tag and *_tail_tag == _complete_tag;
    }

    request_meta read_request_meta() noexcept {
        return load_request_meta(_split_request ? _split_metadata.data() : _data_head);
    }

    bool is_split_request() const noexcept { return _split_request; }

    std::optional<rpc_payload> split_request_payload() const {
        if (!_split_request || !_split_read_complete) return std::nullopt;
        return rpc_payload::from_dma(_split_destination->field, _datas.front()->payload, 0, _transport_size);
    }

    void from_net_context(memory_pool<::ibv_recv_wr>::net_context* ctx) {
        auto* data = reinterpret_cast<metadata*>(ctx->data);
        auto* rm_info = reinterpret_cast<remote_info*>(
          reinterpret_cast<char*>(data) + metadata_header_size);
        _data_count += data->io_count;
        _transport_size += data->io_length;

        if (not _rm_infos) {
            _rm_infos = std::make_unique<remote_info[]>(
              data->metadata_count * data->io_count);
        }

        auto* rm_infos = _rm_infos.get();

        SPDK_DEBUGLOG(
          msg,
          "[%p] _data_count: %ld, _transport_size: %ld, data->io_count: %d, "
          "data->io_length: %d, data->is_lined: %d, data->correlation_index: %d, "
          "data->metadata_count: %d, data->serial_no: %d, _last_rm_info_index: %d, "
          "_rm_infos size: %d\n",
          this, _data_count, _transport_size, data->io_count, data->io_length,
          data->is_inlined, data->correlation_index, data->metadata_count,
          data->serial_no, _last_rm_info_index, data->metadata_count * data->io_count);

        for (uint32_t i{0}; i < data->io_count; ++i) {
            rm_infos[_last_rm_info_index].raddr = rm_info[i].raddr;
            rm_infos[_last_rm_info_index].rkey = rm_info[i].rkey;
            ++_last_rm_info_index;
        }

        if (data->serial_no + 1 == data->metadata_count) {
            _is_metadata_complete = true;
            _serialized_size = _transport_size - 2 * _rdma_read_tag_length;
            if (has_enough_memory()) {
                alloc_reply_data();
            }
        }
    }

    void serialize_data(void* meta_src, const size_t meta_size, const google::protobuf::Message* request,
                        const rpc_payload* bytes = nullptr) {
        if (_split_source) {
            auto* metadata = _metas.front();
            const auto size = request->ByteSizeLong();
            const auto request_prefix = _split_native_key ? meta_size : 0;
            const auto address = _split_native_key ? reinterpret_cast<uint64_t>(_split_source->data.get()) :
                _datas.front()->sge.addr;
            const auto key = _split_native_key ? *_split_native_key : _datas.front()->mr->rkey;
            const auto wire = split_frame::encode(_correlation_index, static_cast<uint16_t>(size + request_prefix),
                _split_source->field_number, _split_source->size, address, key);
            std::memcpy(metadata->data, &wire, sizeof(wire));
            if (request_prefix) std::memcpy(metadata->data + sizeof(wire), meta_src, request_prefix);
            if (!request->SerializeToArray(metadata->data + sizeof(wire) + request_prefix, static_cast<int>(size)))
                throw std::runtime_error("serialize split RDMA metadata failed");
            metadata->sge.length = static_cast<uint32_t>(sizeof(wire) + request_prefix + size);
            if (!_split_native_key) {
                _split_source->data.reset();
                _split_source->dma_owner.reset();
            }
            return;
        }
        std::ptrdiff_t off{0};
        if (meta_src) {
            off = meta_size;
        }

        auto ser_size = request->ByteSizeLong();
        if (_is_inlined) {
            auto* data = reinterpret_cast<inline_data*>(_metas[0]->data);
            auto* content = reinterpret_cast<char*>(data) + inline_data_header_size;
            if (meta_src) {
                std::memcpy(content, meta_src, meta_size);
            }
            if (bytes) {
                ser_size += bytes->encoded_size();
                google::protobuf::io::ArrayOutputStream stream(content + off, ser_size);
                encode(stream, *request, bytes);
            } else {
                request->SerializeToArray(content + off, ser_size);
            }
            data->io_length = static_cast<uint32_t>(ser_size);
            SPDK_DEBUGLOG(msg, "serialized size is %lu + %d\n", meta_size, data->io_length);

            return;
        }

        if (meta_src) write_payload_prefix(meta_src, meta_size);
        registered_output stream(*this, _rdma_read_tag_length + meta_size);
        const bool serialized = encode(stream, *request, bytes);
        assert(serialized);
        if (serialized) {
            fill_rdma_read_tag(&_complete_tag);
            const size_t tail_size = (_transport_size - 1) % _data_chunk_size + 1;
            const size_t padding = std::min((512 - tail_size % 512) % 512, static_cast<size_t>(_datas.back()->sge.length) - tail_size);
            if (padding)
                std::memset(_datas.back()->data + tail_size, 0, padding);
        }
    }

    void serialize_data(reply_meta* meta) {
        assert(_is_inlined);

        auto* data = reinterpret_cast<inline_data*>(_metas[0]->data);
        auto* content = reinterpret_cast<char*>(data) + inline_data_header_size;
        std::memcpy(content, meta, reply_meta_size);
    }

    bool unserialize_data(google::protobuf::Message* m, const std::ptrdiff_t start_off = 0,
                          rpc_controller* controller = nullptr) {
        if (_split_request) {
            return _split_read_complete && _split_metadata.size() >= request_meta_size &&
                m->ParseFromArray(_split_metadata.data() + request_meta_size,
                                  static_cast<int>(_split_metadata.size() - request_meta_size));
        }
        if (_split_destination) {
            if (!_split_read_complete ||
                !m->ParseFromArray(_split_metadata.data(), static_cast<int>(_split_metadata.size()))) return false;
            if (_native_read_bytes) {
                return controller && controller->attach_response_bytes(*m, _split_destination->field,
                    std::move(_native_read_bytes), _transport_size);
            }
            const auto* field = m->GetDescriptor()->FindFieldByNumber(_split_destination->field);
            std::string scratch;
            if (!field || field->is_repeated() || field->type() != google::protobuf::FieldDescriptor::TYPE_BYTES ||
                !m->GetReflection()->GetStringReference(*m, field, &scratch).empty()) return false;
            std::string bytes;
            bytes.reserve(_split_destination->payload_size);
            for (const auto* segment : _datas) bytes.append(segment->data, segment->sge.length);
            m->GetReflection()->SetString(m, field, std::move(bytes));
            return true;
        }
        if (start_off < 0 || static_cast<size_t>(start_off) > _serialized_size) return false;
        if (_data_count == 1) {
            return m->ParseFromArray(_data_head + start_off, _serialized_size - start_off);
        }
        registered_input stream(*this, _rdma_read_tag_length + start_off);
        return m->ParseFromZeroCopyStream(&stream);
    }

    bool has_partial_send() const noexcept {
        return _meta_start_offset != 0;
    }

    bool has_partial_read() const noexcept {
        return _data_start_offset != 0;
    }

    bool mark_bad_read(::ibv_send_wr* bad) noexcept {
        if (_native_read_bytes) return !bad || bad == &_native_read_wr;
        return mark_bad_post(
          bad,
          _data_start_offset,
          &(_datas[_data_start_offset]->wr),
          _datas.size());
    }

    bool mark_bad_send(::ibv_send_wr* bad) noexcept {
        return mark_bad_post(
          bad,
          _meta_start_offset,
          &(_metas[_meta_start_offset]->wr),
          _metas.size());
    }

    ::ibv_send_wr* make_read_request(std::function<uint64_t()> wr_id_gen, const bool should_signal = false) noexcept {
        if (_native_read_bytes) {
            _native_read_wr.wr_id = _split_read_wr_id = wr_id_gen();
            _native_read_wr.sg_list = &_native_read_sge;
            _native_read_wr.num_sge = 1;
            _native_read_wr.opcode = IBV_WR_RDMA_READ;
            _native_read_wr.send_flags = IBV_SEND_SIGNALED;
            _native_read_wr.wr.rdma.remote_addr = _split_destination->remote_address;
            _native_read_wr.wr.rdma.rkey = _split_destination->remote_key;
            return &_native_read_wr;
        }
        SPDK_DEBUGLOG(msg,
          "_data_start_offset: %ld, wrs_length: %ld\n",
          _data_start_offset, _data_count);

        if (_data_start_offset != 0) {
            auto& first = _datas[_data_start_offset]->wr;
            if (should_signal) first.send_flags |= IBV_SEND_SIGNALED;
            return &first;
        }

        auto* rm_infos = _rm_infos.get();
        // Read only the byte length advertised on the wire. The remote slot
        // may have less padding capacity than our local destination.
        decltype(_transport_size) tmp_sge_len{_transport_size};
        for (size_t i{0}; i < _data_count; ++i) {
            _datas[i]->wr.wr_id = wr_id_gen();
            _datas[i]->wr.opcode = IBV_WR_RDMA_READ;
            _datas[i]->wr.send_flags = 0;
            if (_split_destination) {
                _datas[i]->wr.wr.rdma.remote_addr = _split_destination->remote_address +
                    (_transport_size - tmp_sge_len);
                _datas[i]->wr.wr.rdma.rkey = _split_destination->remote_key;
            } else {
                _datas[i]->wr.wr.rdma.remote_addr = uint64_t(rm_infos[i].raddr);
                _datas[i]->wr.wr.rdma.rkey = rm_infos[i].rkey;
            }
            _datas[i]->sge.length = _split_request ? tmp_sge_len : std::min(tmp_sge_len, _data_pool->element_size());
            tmp_sge_len -= _datas[i]->sge.length;
        }


        for (size_t i{0}; i < _data_count - 1; ++i) {
            _datas[i]->wr.next = &(_datas[i + 1]->wr);
        }
        _datas[_data_count - 1]->wr.next = nullptr;
        if (_split_destination) {
            auto& last = _datas.back()->wr;
            last.send_flags |= IBV_SEND_SIGNALED;
            _split_read_wr_id = last.wr_id;
        }

        if (should_signal) {
            _datas[0]->wr.send_flags = IBV_SEND_SIGNALED;
        }

        return &(_datas[0]->wr);
    }

    ::ibv_send_wr* make_send_request(std::function<uint64_t()> wr_id_gen, const bool should_signal = false) noexcept {
        SPDK_DEBUGLOG(msg,
          "_meta_start_offset: %ld, wrs_length: %ld\n",
          _meta_start_offset, _meta_count);

        if (_meta_start_offset != 0) {
            auto& first = _metas[_meta_start_offset]->wr;
            if (should_signal) first.send_flags |= IBV_SEND_SIGNALED;
            return &first;
        }

        for (auto* m : _metas) {
            m->wr.wr_id = wr_id_gen();
            m->wr.opcode = IBV_WR_SEND;
            m->wr.send_flags = 0;
        }

        if (should_signal) {
            _metas[0]->wr.send_flags = IBV_SEND_SIGNALED;
        }

        if (_metas.size() > 1) {
            for (size_t i{1}; i < _metas.size(); ++i) {
                _metas[i - 1]->wr.next = &(_metas[i]->wr);
            }
        }
        _metas[_metas.size() - 1]->wr.next = nullptr;

        return &(_metas[0]->wr);
    }

private:

    static bool encode(google::protobuf::io::ZeroCopyOutputStream& stream,
                       const google::protobuf::Message& message, const rpc_payload* bytes) {
        if (!bytes) return message.SerializeToZeroCopyStream(&stream);
        google::protobuf::io::CodedOutputStream output(&stream);
        if (!message.SerializeToCodedStream(&output)) return false;
        bytes->write_to(output);
        return !output.HadError();
    }

    class registered_cursor {
    public:
        registered_cursor(transport_data& owner, size_t start)
          : _owner(owner), _start(start), _position(start) {}

        bool next(void** data, int* size) {
            const size_t end = _rdma_read_tag_length + _owner._serialized_size;
            if (_position >= end) return false;
            const auto chunk = _position / _owner._data_chunk_size;
            const auto offset = _position % _owner._data_chunk_size;
            const auto available = std::min(end - _position, _owner._data_chunk_size - offset);
            *data = static_cast<char*>(_owner._datas[chunk]->data) + offset;
            *size = static_cast<int>(available);
            _position += available;
            return true;
        }

        void back_up(int size) { _position -= size; }
        bool skip(int size) {
            const size_t end = _rdma_read_tag_length + _owner._serialized_size;
            const auto count = std::min(static_cast<size_t>(size), end - _position);
            _position += count;
            return count == static_cast<size_t>(size);
        }
        int64_t count() const { return _position - _start; }

    private:
        transport_data& _owner;
        size_t _start;
        size_t _position;
    };

    class registered_output final : public google::protobuf::io::ZeroCopyOutputStream {
    public:
        registered_output(transport_data& owner, size_t start) : _cursor(owner, start) {}
        bool Next(void** data, int* size) override { return _cursor.next(data, size); }
        void BackUp(int size) override { _cursor.back_up(size); }
        int64_t ByteCount() const override { return _cursor.count(); }

    private:
        registered_cursor _cursor;
    };

    class registered_input final : public google::protobuf::io::ZeroCopyInputStream {
    public:
        registered_input(transport_data& owner, size_t start) : _cursor(owner, start) {}
        bool Next(const void** data, int* size) override {
            void* buffer{};
            if (!_cursor.next(&buffer, size)) return false;
            *data = buffer;
            return true;
        }
        void BackUp(int size) override { _cursor.back_up(size); }
        bool Skip(int size) override { return _cursor.skip(size); }
        int64_t ByteCount() const override { return _cursor.count(); }

    private:
        registered_cursor _cursor;
    };

    void write_payload_prefix(const void* source, size_t size) {
        registered_cursor cursor(*this, _rdma_read_tag_length);
        const auto* bytes = static_cast<const char*>(source);
        while (size) {
            void* destination{};
            int capacity{};
            if (!cursor.next(&destination, &capacity)) return;
            const auto copied = std::min(size, static_cast<size_t>(capacity));
            std::memcpy(destination, bytes, copied);
            size -= copied;
            bytes += copied;
        }
    }

    bool mark_bad_post(::ibv_send_wr* bad, size_t& offset_marker, ::ibv_send_wr* wrs, const size_t wrs_length) noexcept {
        auto offset = offset_marker;
        for (auto* curr_wr = wrs; curr_wr && offset < wrs_length; curr_wr = curr_wr->next, ++offset) {
            if (curr_wr == bad) {
                offset_marker = offset;
                return true;
            }
        }

        return false;
    }

    [[gnu::always_inline]] size_t max_inline_size() noexcept {
        return _meta_pool->element_size() - inline_data_header_size;
    }

    [[gnu::always_inline]] size_t max_remote_info_size() noexcept {
        auto rm_info_size = _meta_pool->element_size() - metadata_header_size;
        auto size_f = static_cast<double>(rm_info_size) / sizeof(remote_info);

        return static_cast<size_t>(std::floor(size_f));
    }

    [[gnu::always_inline]] size_t metadata_size() noexcept {
        return sizeof(remote_info) * _data_count + metadata_header_size;
    }

    bool has_enough_memory(bool preserve_receive_slot = false) noexcept {
        if (not _is_inlined) {
            auto ret = _data_count <= _data_pool->size() &&
                       _data_pool->has_payload_capacity(_transport_size, preserve_receive_slot);
            if (_meta_pool) {
                ret &= _meta_count <= _meta_pool->size();
            }

            return ret;
        }

        return _meta_count <= _meta_pool->size();
    }

    [[gnu::always_inline]] void fill_rdma_read_tag(const rdma_read_tag_type* tag_val) noexcept {
        *_head_tag = *tag_val;
        *_tail_tag = *tag_val;
    }

    void set_rdma_read_tag() noexcept {
        _head_tag = reinterpret_cast<rdma_read_tag_type*>(_datas[0]->data);
        _data_head = reinterpret_cast<char*>(_head_tag + 1);

        if (_data_count == 1) {
            _tail_tag = _head_tag + _serialized_size + _rdma_read_tag_length;

            SPDK_DEBUGLOG(
              msg,
              "_head_tag: %p, _data_head: %p, _tail_tag: %p, _serialized_size: %lu\n",
              _head_tag, _data_head, _tail_tag, _serialized_size);
        } else {
            auto* last_chunk_addr = reinterpret_cast<char*>(_datas[_data_count - 1]->data);
            auto last_chunk_need_size =
              _serialized_size + _rdma_read_tag_length - (_data_count - 1) * _data_pool->element_size(); // _rdma_read_tag_length for head_tag
            _tail_tag = reinterpret_cast<rdma_read_tag_type*>(last_chunk_addr + last_chunk_need_size);

            SPDK_DEBUGLOG(
              msg,
              "_head_tag: %p, _data_head: %p, _tail_tag: %p, last_chunk_need_size: %lu, _serialized_size: %lu\n",
              _head_tag, _data_head, _tail_tag, last_chunk_need_size, _serialized_size);
        }
    }

    void init_inlined_metadata() noexcept {
        auto* m = reinterpret_cast<inline_data*>(_metas[0]->data);
        m->is_inlined = _inline_tag;
        m->io_length = static_cast<uint32_t>(_transport_size);
        m->correlation_index = _correlation_index;
    }

    [[gnu::always_inline]] void init_metadata(
      metadata* m,
      const uint32_t io_count,
      const uint32_t io_length,
      const uint32_t corr_idx,
      const uint32_t serial_no) noexcept {
        m->is_inlined = _no_inline_tag;
        m->io_count = io_count;
        m->io_length = io_length;
        m->correlation_index = corr_idx;
        m->serial_no = serial_no;
        m->metadata_count = _meta_count;
        SPDK_DEBUGLOG(
          msg,
          "io_count: %d, io_length: %d, corr_idx: %d, serial_no: %d\n",
          io_count, io_length, corr_idx, serial_no);
    }

    [[gnu::always_inline]] void init_metadata(metadata* m) noexcept {
        init_metadata(
          m,
          static_cast<uint32_t>(_data_count),
          static_cast<uint32_t>(_transport_size),
          _correlation_index, 0);
    }

    bool alloc_reply_data() {
        if (_split_request) {
            auto* destination = _data_pool->get_contiguous(_transport_size);
            if (!destination) return false;
            _datas.push_back(destination);
            return true;
        }
        if (!_data_count) return false;
        _datas.resize(_data_count);
        auto contexts = _data_pool->get_bulk(_data_count, _transport_size);
        if (!contexts) {
            _datas.clear();
            return false;
        }
        for (size_t i = 0; i < _data_count; ++i) _datas[i] = contexts[i];
        if (!_split_destination) {
            set_rdma_read_tag();
            fill_rdma_read_tag(&_un_complete_tag);
        }
        return true;
    }

    bool alloc_request_data() {
        if (_is_inlined) {
            _metas.resize(1);
            auto contexts = _meta_pool->get_bulk(1);
            if (!contexts) {
                _metas.clear();
                return false;
            }
            _metas[0] = contexts[0];
            init_inlined_metadata();
            return true;
        }

        _metas.resize(_meta_count);
        _datas.resize(_data_count);
        std::unique_ptr<memory_pool<::ibv_send_wr>::net_context*[]> metadata_contexts;
        if (_meta_count) {
            if (!_meta_pool) {
                _metas.clear();
                _datas.clear();
                return false;
            }
            metadata_contexts = _meta_pool->get_bulk(_meta_count);
            if (!metadata_contexts) {
                _metas.clear();
                _datas.clear();
                return false;
            }
        }
        auto data_contexts = _data_pool->get_bulk(_data_count, _transport_size);
        if (_data_count && !data_contexts) {
            if (metadata_contexts) _meta_pool->put_bulk(std::move(metadata_contexts), _meta_count);
            _metas.clear();
            _datas.clear();
            return false;
        }

        for (size_t i = 0; i < _meta_count; ++i) _metas[i] = metadata_contexts[i];
        for (size_t i = 0; i < _data_count; ++i) _datas[i] = data_contexts[i];
        if (!_meta_count) {
            set_rdma_read_tag();
            fill_rdma_read_tag(&_un_complete_tag);
            return true;
        }

        set_rdma_read_tag();
        fill_rdma_read_tag(&_un_complete_tag);
        SPDK_DEBUGLOG(msg, "_head_tag is %p, _tail_tag is %p\n", _head_tag, _tail_tag);

        if (_meta_count == 1) {
            auto* meta_ptr = reinterpret_cast<metadata*>(_metas[0]->data);
            auto* rm_info = reinterpret_cast<remote_info*>(
              reinterpret_cast<char*>(meta_ptr) + metadata_header_size);
            for (size_t i{0}; i < _data_count; ++i) {
                rm_info[i].raddr = _datas[i]->data;
                rm_info[i].rkey = _datas[i]->mr->rkey;
            }

            init_metadata(meta_ptr);
        } else {
            size_t data_counter{0};
            size_t rm_info_counter{0};
            metadata* meta_ptr{nullptr};
            remote_info* rm_info{nullptr};
            auto max_rm_info = max_remote_info_size();

            for (size_t meta_counter{0}; meta_counter < _meta_count - 1; ++meta_counter) {
                meta_ptr = reinterpret_cast<metadata*>(_metas[meta_counter]->data);
                rm_info = reinterpret_cast<remote_info*>(
                  reinterpret_cast<char*>(meta_ptr) + metadata_header_size);
                for (rm_info_counter = 0; rm_info_counter < max_rm_info; ++rm_info_counter) {
                    rm_info[rm_info_counter].raddr = _datas[data_counter]->data;
                    rm_info[rm_info_counter].rkey = _datas[data_counter]->mr->rkey;
                    ++data_counter;
                }
                init_metadata(
                  meta_ptr,
                  max_rm_info,
                  max_rm_info * _data_chunk_size,
                  _correlation_index, meta_counter);

                SPDK_DEBUGLOG(
                  msg,
                  "correlation index: %d, metadata{io_count: %d, io_length: %d, rm_info_counter: %ld, serial_no: %d}, "
                  "max_rm_info: %ld, _metas.size(): %ld, meta_counter: %ld\n",
                  _correlation_index, meta_ptr->io_count, meta_ptr->io_length, rm_info_counter + 1, meta_ptr->serial_no,
                  max_rm_info, _metas.size(), meta_counter);
            }

            // the last meta chunk
            meta_ptr = reinterpret_cast<metadata*>(_metas[_meta_count - 1]->data);
            rm_info = reinterpret_cast<remote_info*>(
              reinterpret_cast<char*>(meta_ptr) + metadata_header_size);
            rm_info_counter = 0;
            for (size_t i{data_counter}; i < _data_count; ++i) {
                rm_info[rm_info_counter].raddr = _datas[i]->data;
                rm_info[rm_info_counter].rkey = _datas[i]->mr->rkey;
                ++rm_info_counter;
            }
            init_metadata(
              meta_ptr,
              _data_count - data_counter,
              _transport_size - (_meta_count - 1) * _data_chunk_size * max_rm_info,
              _correlation_index,
              _meta_count - 1);

            SPDK_DEBUGLOG(
              msg,
              "_transport_size: %ld, _meta_count: %ld, _data_count: %ld, data_counter: %ld\n",
              _transport_size, _meta_count, _data_count, data_counter);

            SPDK_DEBUGLOG(
              msg,
              "correlation index: %d, metadata{io_count: %d, io_length: %d, rm_info_counter: %ld, serial_no: %d}, "
              "max_rm_info: %ld, _metas.size(): %ld, meta_counter: %ld\n",
              _correlation_index, meta_ptr->io_count, meta_ptr->io_length, rm_info_counter + 1, meta_ptr->serial_no,
              max_rm_info, _metas.size(), _meta_count - 1);
        }
        return true;
    }

    void init() noexcept {
        if (_transport_size <= max_inline_size()) {
            _meta_count = 1;
            _is_inlined = true;
            SPDK_DEBUGLOG(msg, "created inlined transport\n");
        } else {
            if (_transport_size <= _data_chunk_size) {
                _data_count = 1;
                _meta_count = 1;
            } else {
                auto trans_size_f = static_cast<double>(_transport_size);
                auto io_count_f = std::ceil(trans_size_f / _data_chunk_size);
                _data_count = static_cast<size_t>(io_count_f);
                auto max_rm_info = static_cast<double>(max_remote_info_size());
                auto num_meta_f = static_cast<double>(_data_count) / max_rm_info;

                SPDK_DEBUGLOG(
                  msg,
                  "metadata_size(): %ld, _data_count: %ld, num_meta_f: %f\n",
                  metadata_size(), _data_count, num_meta_f);

                if (fabs(num_meta_f - double{0.0}) <= std::numeric_limits<double>::epsilon()) {
                    _meta_count = 1;
                } else {
                    _meta_count = static_cast<size_t>(std::ceil(num_meta_f));
                }
            }
        }

        SPDK_DEBUGLOG(
          msg,
          "transport size: %ld, _is_inlined: %d, _meta_count: %ld, _data_count: %ld\n",
          _transport_size, _is_inlined, _meta_count, _data_count);
    }

private:

    bool _is_inlined{false};
    correlation_index_type _correlation_index{0};
    std::shared_ptr<memory_pool<::ibv_send_wr>> _meta_pool{nullptr};
    std::shared_ptr<memory_pool<::ibv_send_wr>> _data_pool{nullptr};
    size_t _transport_size{0};
    size_t _serialized_size{0};
    size_t _meta_count{0};
    size_t _data_count{0};
    size_t _data_chunk_size{0};

    std::vector<memory_pool<::ibv_send_wr>::net_context*> _metas;
    std::vector<memory_pool<::ibv_send_wr>::net_context*> _datas;

    std::unique_ptr<remote_info[]> _rm_infos{nullptr};
    uint32_t _last_rm_info_index{0};
    bool _is_metadata_complete{false};

    rdma_read_tag_type* _head_tag{nullptr};
    rdma_read_tag_type* _tail_tag{nullptr};
    char* _data_head{nullptr};
    size_t _meta_start_offset{0};
    size_t _data_start_offset{0};

    std::shared_ptr<char> _native_read_bytes;
    ibv_sge _native_read_sge{};
    ibv_send_wr _native_read_wr{};
    std::optional<rpc_payload> _split_source;
    std::optional<uint32_t> _split_native_key;
    std::optional<split_frame> _split_destination;
    std::string _split_metadata;
    uint64_t _split_read_wr_id{};
    bool _split_read_complete{};
    bool _split_request{};

    static constexpr uint32_t _magic_no{0xffff};
};

} // namespace rdma
} // namespace msg
