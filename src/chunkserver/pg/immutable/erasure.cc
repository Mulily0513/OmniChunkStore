#include "erasure.h"
#include "checksum.h"

#include <array>
#include <cerrno>
#include <isa-l/erasure_code.h>
#include <memory>
#include <openssl/evp.h>
#include <vector>

namespace immutable::erasure {
int reconstruct(uint32_t data, uint32_t parity, std::span<const uint32_t> slots,
                std::span<const std::string_view> sources, uint32_t missing, std::span<char> output) {
    if (!supported(data, parity) || slots.size() != data || sources.size() != data || missing >= data + parity ||
        output.size() > checksum::max_size / data) return -EINVAL;
    constexpr size_t max_data = 8;
    std::array<unsigned char, max_data * max_slots> generator{};
    gf_gen_cauchy1_matrix(generator.data(), data + parity, data);
    std::array<unsigned char, max_data * max_data> matrix{}, inverse{};
    std::array<unsigned char*, max_data> inputs{};
    uint32_t seen = 1U << missing;
    for (uint32_t index = 0; index < data; ++index) {
        const auto slot = slots[index];
        if (slot >= data + parity || (seen & (1U << slot)) || sources[index].size() != output.size()) return -EINVAL;
        seen |= 1U << slot;
        std::copy_n(generator.data() + slot * data, data, matrix.data() + index * data);
        inputs[index] = reinterpret_cast<unsigned char*>(const_cast<char*>(sources[index].data()));
    }
    if (output.empty()) return 0;
    if (gf_invert_matrix(matrix.data(), inverse.data(), data) != 0) return -EILSEQ;
    std::array<unsigned char, max_data> coefficients{};
    for (uint32_t column = 0; column < data; ++column)
        for (uint32_t row = 0; row < data; ++row)
            coefficients[column] ^= gf_mul(generator[missing * data + row], inverse[row * data + column]);
    std::array<unsigned char, 32 * max_data> tables{};
    ec_init_tables(data, 1, coefficients.data(), tables.data());
    auto* destination = reinterpret_cast<unsigned char*>(output.data());
    ec_encode_data(output.size(), data, 1, tables.data(), inputs.data(), &destination);
    return 0;
}

int reconstruct_verified(uint32_t data, uint32_t parity, std::span<const uint32_t> slots,
                         std::span<const std::string_view> sources, uint32_t missing, std::span<char> output,
                         uint32_t original_size, std::string_view content_id) {
    if (!supported(data, parity) || original_size > checksum::max_size ||
        output.size() != (original_size + data - 1) / data || content_id.size() != content_id_size) return -EINVAL;
    if (const int rc = reconstruct(data, parity, slots, sources, missing, output)) return rc;

    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> digest(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!digest) return -ENOMEM;
    if (EVP_DigestInit_ex(digest.get(), EVP_sha256(), nullptr) != 1) return -EIO;
    std::vector<char> scratch;
    size_t remaining = original_size;
    for (uint32_t slot = 0; slot < data && !output.empty(); ++slot) {
        std::string_view bytes;
        if (const auto source = std::find(slots.begin(), slots.end(), slot); source != slots.end()) {
            bytes = sources[source - slots.begin()];
        } else if (slot == missing) {
            bytes = {output.data(), output.size()};
        } else {
            scratch.resize(output.size());
            if (const int rc = reconstruct(data, parity, slots, sources, slot, scratch)) return rc;
            bytes = {scratch.data(), scratch.size()};
        }
        const auto count = std::min(remaining, bytes.size());
        if (EVP_DigestUpdate(digest.get(), bytes.data(), count) != 1) return -EIO;
        for (const auto padding : bytes.substr(count)) if (padding) return -EILSEQ;
        remaining -= count;
    }
    std::array<unsigned char, content_id_size> hash{};
    unsigned int size{};
    if (EVP_DigestFinal_ex(digest.get(), hash.data(), &size) != 1 || size != hash.size()) return -EIO;
    return content_id == std::string_view(reinterpret_cast<const char*>(hash.data()), hash.size()) ? 0 : -EILSEQ;
}
}
