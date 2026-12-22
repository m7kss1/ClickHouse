#include <Processors/Formats/Impl/MCAPFileReader.h>

#include <IO/Deflate/Checksums.h>
#include <IO/ReadBuffer.h>
#include <Common/Exception.h>
#include <base/unaligned.h>

#include <lz4frame.h>
#include <zstd.h>

#include <algorithm>
#include <array>
#include <limits>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int INCORRECT_DATA;
    extern const int LZ4_DECODER_FAILED;
    extern const int UNKNOWN_COMPRESSION_METHOD;
    extern const int ZSTD_DECODER_FAILED;
}

namespace
{

constexpr std::string_view magic = "\x89MCAP0\r\n";

enum Opcode : UInt8
{
    Footer = 0x02,
    Schema = 0x03,
    Channel = 0x04,
    Message = 0x05,
    Chunk = 0x06,
    DataEnd = 0x0F,
};

/// The opcode and the length of the record.
constexpr size_t record_header_size = sizeof(UInt8) + sizeof(UInt64);

/// A block of zstd gives at most 128 KiB from 4 bytes, a byte of lz4 gives at most 255 bytes.
constexpr UInt64 max_zstd_ratio = 128 * 1024 / 4;
constexpr UInt64 max_lz4_ratio = 255;

class RecordFields
{
public:
    RecordFields(std::string_view fields_, std::string_view record_name_)
        : fields(fields_)
        , record_name(record_name_)
    {
    }

    std::string_view take(UInt64 size)
    {
        if (size > fields.size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP {} record: a field of {} bytes does not fit into the {} bytes that are left",
                record_name, size, fields.size());

        const std::string_view res = fields.substr(0, size);
        fields.remove_prefix(size);
        return res;
    }

    template <typename T>
    T read()
    {
        return unalignedLoadLittleEndian<T>(take(sizeof(T)).data());
    }

    /// A string or a map: its size in 4 bytes, then its bytes.
    std::string_view readPrefixed()
    {
        return take(read<UInt32>());
    }

    std::string_view takeRest()
    {
        return std::exchange(fields, {});
    }

    [[nodiscard]] bool empty() const { return fields.empty(); }

private:
    std::string_view fields;
    std::string_view record_name;
};

constexpr UInt32 unknown_id = std::numeric_limits<UInt32>::max();

UInt32 findIndex(const VectorWithMemoryTracking<UInt32> & index_by_id, UInt16 id)
{
    return id < index_by_id.size() ? index_by_id[id] : unknown_id;
}

void setIndex(VectorWithMemoryTracking<UInt32> & index_by_id, UInt16 id, size_t index)
{
    if (id >= index_by_id.size())
        index_by_id.resize(static_cast<size_t>(id) + 1, unknown_id);
    index_by_id[id] = static_cast<UInt32>(index);
}

[[noreturn]] void throwInvalidOpcode()
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP record has the opcode 0, which is not valid");
}

}

/// Keeps the decompression contexts between chunks.
class MCAPFileReader::Decompressor
{
public:
    ~Decompressor()
    {
        ZSTD_freeDCtx(zstd_context);
        LZ4F_freeDecompressionContext(lz4_context);
    }

    /// Both return the number of bytes written to `to`.
    size_t decompressZSTD(std::string_view from, PaddedPODArray<char> & to)
    {
        if (!zstd_context)
            zstd_context = ZSTD_createDCtx();
        if (!zstd_context)
            throw Exception(ErrorCodes::ZSTD_DECODER_FAILED, "Cannot create a zstd decompression context");

        const size_t res = ZSTD_decompressDCtx(zstd_context, to.data(), to.size(), from.data(), from.size());
        if (ZSTD_isError(res))
            throw Exception(ErrorCodes::ZSTD_DECODER_FAILED, "Cannot decompress an MCAP chunk: {}", ZSTD_getErrorName(res));
        return res;
    }

    size_t decompressLZ4(std::string_view from, PaddedPODArray<char> & to)
    {
        if (!lz4_context && LZ4F_isError(LZ4F_createDecompressionContext(&lz4_context, LZ4F_VERSION)))
            throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Cannot create an lz4 decompression context");
        /// A chunk that failed leaves the context inside its frame.
        LZ4F_resetDecompressionContext(lz4_context);

        /// The output is one buffer, so lz4 can refer to the bytes that it wrote before.
        LZ4F_decompressOptions_t options{};
        options.stableDst = 1;

        size_t written = 0;
        /// Zero at the end of a frame.
        size_t hint = 0;
        while (!from.empty())
        {
            size_t to_size = to.size() - written;
            size_t from_size = from.size();
            hint = LZ4F_decompress(lz4_context, to.data() + written, &to_size, from.data(), &from_size, &options);
            if (LZ4F_isError(hint))
                throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Cannot decompress an MCAP chunk: {}", LZ4F_getErrorName(hint));

            /// The frame has more bytes than `to` can take.
            if (to_size == 0 && from_size == 0)
                break;

            written += to_size;
            from.remove_prefix(from_size);
        }

        if (hint != 0)
            throw Exception(ErrorCodes::LZ4_DECODER_FAILED,
                "Cannot decompress an MCAP chunk: its lz4 frame is not complete or is longer than the chunk declares");
        return written;
    }

private:
    ZSTD_DCtx * zstd_context = nullptr;
    LZ4F_dctx * lz4_context = nullptr;
};

MCAPFileReader::MCAPFileReader(ReadBuffer & in_, bool verify_checksums_)
    : in(in_)
    , verify_checksums(verify_checksums_)
    , decompressor(std::make_unique<Decompressor>())
{
    /// The schema of the channels without a schema.
    schemas.emplace_back();
    setIndex(schema_index_by_id, 0, 0);
}

MCAPFileReader::~MCAPFileReader() = default;

void MCAPFileReader::readExact(char * to, size_t size, std::string_view what)
{
    const size_t bytes_read = in.read(to, size);
    if (bytes_read != size)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the MCAP file while reading {}: {} bytes are needed, {} are left", what, size, bytes_read);
}

void MCAPFileReader::skip(size_t size, std::string_view what)
{
    const size_t bytes_skipped = in.tryIgnore(size);
    if (bytes_skipped != size)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the MCAP file while reading {}: {} bytes are needed, {} are left", what, size, bytes_skipped);
}

std::string_view MCAPFileReader::readRecord(size_t size, std::string_view what)
{
    if (size == 0)
        return {};

    if (!in.eof() && in.available() >= size)
    {
        const std::string_view record(in.position(), size);
        in.position() += size;
        return record;
    }

    /// The buffer grows as the bytes arrive, so a damaged size does not allocate more than the input has.
    record_buffer.clear();
    while (record_buffer.size() < size)
    {
        if (in.eof())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                "Unexpected end of the MCAP file while reading {}: {} bytes are needed, {} are left",
                what, size, record_buffer.size());

        const size_t part_size = std::min(in.available(), size - record_buffer.size());
        record_buffer.insert(in.position(), in.position() + part_size);
        in.position() += part_size;
    }
    return {record_buffer.data(), record_buffer.size()};
}

void MCAPFileReader::readMagic()
{
    std::array<char, magic.size()> bytes{};
    readExact(bytes.data(), bytes.size(), "the magic bytes");
    if (std::string_view(bytes.data(), bytes.size()) != magic)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Not an MCAP file: the magic bytes are wrong at the {} of the file", section == Section::Magic ? "start" : "end");
}

void MCAPFileReader::addSchema(std::string_view record)
{
    RecordFields fields(record, "Schema");
    const auto id = fields.read<UInt16>();
    /// All records of one id are identical, so the first one is enough.
    if (findIndex(schema_index_by_id, id) != unknown_id)
        return;

    MCAPSchema schema;
    schema.id = id;
    schema.name.assign(fields.readPrefixed());
    schema.encoding.assign(fields.readPrefixed());
    schema.data.assign(fields.readPrefixed());

    schemas.push_back(std::move(schema));
    setIndex(schema_index_by_id, id, schemas.size() - 1);
}

void MCAPFileReader::addChannel(std::string_view record)
{
    RecordFields fields(record, "Channel");
    const auto id = fields.read<UInt16>();
    if (findIndex(channel_index_by_id, id) != unknown_id)
        return;

    MCAPChannel channel;
    channel.id = id;
    const auto schema_id = fields.read<UInt16>();
    channel.schema_index = findIndex(schema_index_by_id, schema_id);
    if (channel.schema_index == unknown_id)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "MCAP channel {} refers to the schema {}, which is not defined before it", id, schema_id);
    channel.topic.assign(fields.readPrefixed());
    channel.message_encoding.assign(fields.readPrefixed());

    RecordFields metadata(fields.readPrefixed(), "Channel");
    while (!metadata.empty())
    {
        const std::string_view key = metadata.readPrefixed();
        const std::string_view value = metadata.readPrefixed();
        channel.metadata.emplace_back(key, value);
    }

    channels.push_back(std::move(channel));
    setIndex(channel_index_by_id, id, channels.size() - 1);
}

void MCAPFileReader::readMessage(std::string_view record, MCAPMessage & message) const
{
    RecordFields fields(record, "Message");
    const auto channel_id = fields.read<UInt16>();
    message.channel_index = findIndex(channel_index_by_id, channel_id);
    if (message.channel_index == unknown_id)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "MCAP message refers to the channel {}, which is not defined before it", channel_id);

    message.sequence = fields.read<UInt32>();
    message.log_time = fields.read<UInt64>();
    message.publish_time = fields.read<UInt64>();
    message.data = fields.takeRest();
}

void MCAPFileReader::openChunk(std::string_view record)
{
    RecordFields fields(record, "Chunk");
    /// The times of the first and of the last message.
    fields.take(2 * sizeof(UInt64));
    const auto uncompressed_size = fields.read<UInt64>();
    const auto uncompressed_crc = fields.read<UInt32>();
    const std::string_view compression = fields.readPrefixed();
    const std::string_view records = fields.take(fields.read<UInt64>());

    if (compression.empty())
    {
        chunk_records = records;
    }
    else
    {
        const bool is_zstd = compression == "zstd";
        if (!is_zstd && compression != "lz4")
            throw Exception(ErrorCodes::UNKNOWN_COMPRESSION_METHOD, "MCAP chunk has the unknown compression '{}'", compression);

        /// A damaged size must not allocate more than the input can fill.
        if (uncompressed_size / (is_zstd ? max_zstd_ratio : max_lz4_ratio) > records.size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP chunk: {} compressed bytes cannot give the {} bytes that it declares", records.size(), uncompressed_size);

        chunk_buffer.resize(uncompressed_size);
        const size_t size = is_zstd ? decompressor->decompressZSTD(records, chunk_buffer) : decompressor->decompressLZ4(records, chunk_buffer);
        if (size != uncompressed_size)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP chunk: it has {} bytes after decompression, but declares {}", size, uncompressed_size);

        chunk_records = {chunk_buffer.data(), chunk_buffer.size()};
    }

    /// Zero means that the writer did not calculate the checksum.
    if (verify_checksums && uncompressed_crc != 0)
    {
        const UInt32 crc = Deflate::crc32(0, chunk_records.data(), chunk_records.size());
        if (crc != uncompressed_crc)
            throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH,
                "Checksum of an MCAP chunk does not match: the chunk declares {}, the records give {}. "
                "The setting `input_format_mcap_verify_checksums` disables the check", uncompressed_crc, crc);
    }
}

bool MCAPFileReader::next(MCAPMessage & message)
{
    while (true)
    {
        UInt8 opcode = 0;
        std::string_view record;

        if (!chunk_records.empty())
        {
            RecordFields records(chunk_records, "Chunk");
            opcode = records.read<UInt8>();
            record = records.take(records.read<UInt64>());
            chunk_records = records.takeRest();

            if (opcode == 0)
                throwInvalidOpcode();
            if (opcode == Chunk)
                throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP chunk has a Chunk record inside");
        }
        else
        {
            if (section == Section::End)
                return false;

            if (section == Section::Magic)
            {
                readMagic();
                section = Section::Data;
            }

            char header[record_header_size];
            readExact(header, sizeof(header), "the header of a record");
            opcode = header[0];
            const auto size = unalignedLoadLittleEndian<UInt64>(header + sizeof(UInt8));

            if (opcode == 0)
                throwInvalidOpcode();

            if (opcode == Footer)
            {
                skip(size, "the Footer record");
                section = Section::End;
                readMagic();
                if (!in.eof())
                    throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP file has data after its end");
                return false;
            }

            const bool has_messages = opcode == Message || opcode == Chunk;
            if (section == Section::Summary && has_messages)
                throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP file has messages after the Data End record");

            /// The summary section repeats the schemas and the channels of the data section.
            if (section == Section::Summary || !(has_messages || opcode == Schema || opcode == Channel))
            {
                if (opcode == DataEnd)
                    section = Section::Summary;
                skip(size, "a record");
                continue;
            }

            record = readRecord(size, "a record");
        }

        switch (opcode)
        {
            case Schema:
                addSchema(record);
                break;
            case Channel:
                addChannel(record);
                break;
            case Message:
                readMessage(record, message);
                return true;
            case Chunk:
                openChunk(record);
                break;
            default:
                break;
        }
    }
}

}
