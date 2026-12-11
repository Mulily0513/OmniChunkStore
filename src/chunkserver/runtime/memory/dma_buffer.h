// Copyright (c) 2026 OmniStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

namespace runtime::memory {

namespace detail {
struct dma_buffer_pool_state;
struct dma_buffer_slot;
}

// A non-owning view. The caller must keep the originating dma_buffer alive
// until every use of the view has completed.
class buffer_view {
public:
    constexpr buffer_view() noexcept = default;
    constexpr buffer_view(const char* data, size_t size) noexcept : _data(data), _size(size) {}

    constexpr const char* data() const noexcept { return _data; }
    constexpr size_t size() const noexcept { return _size; }
    constexpr bool empty() const noexcept { return _size == 0; }
    constexpr explicit operator bool() const noexcept { return _data != nullptr || _size == 0; }
    std::optional<buffer_view> subview(size_t offset, size_t length) const noexcept;

private:
    const char* _data{};
    size_t _size{};
};

// Copying a handle shares one bounded pool allocation. The final handle
// returns its slot to the originating pool, including when released on a
// different thread. Views do not extend this lifetime.
class dma_buffer {
public:
    dma_buffer() noexcept = default;
    dma_buffer(const dma_buffer&) noexcept;
    dma_buffer& operator=(const dma_buffer&) noexcept;
    dma_buffer(dma_buffer&&) noexcept;
    dma_buffer& operator=(dma_buffer&&) noexcept;
    ~dma_buffer();

    explicit operator bool() const noexcept { return _slot != nullptr; }
    char* data() noexcept;
    const char* data() const noexcept;
    size_t size() const noexcept { return _size; }
    size_t capacity() const noexcept;
    uint32_t owner_shard() const noexcept;
    int numa_node() const noexcept;
    bool set_size(size_t size) noexcept;
    std::optional<buffer_view> view(size_t offset, size_t length) const noexcept;

private:
    friend class dma_buffer_pool;
    dma_buffer(std::shared_ptr<detail::dma_buffer_pool_state>, detail::dma_buffer_slot*, size_t) noexcept;
    void release() noexcept;

    std::shared_ptr<detail::dma_buffer_pool_state> _state;
    detail::dma_buffer_slot* _slot{};
    size_t _size{};
};

} // namespace runtime::memory