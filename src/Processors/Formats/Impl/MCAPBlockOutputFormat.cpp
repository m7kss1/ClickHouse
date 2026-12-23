#include <Processors/Formats/Impl/MCAPBlockOutputFormat.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/config_version.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <IO/Deflate/Checksums.h>
#include <IO/WriteBuffer.h>
#include <Interpreters/castColumn.h>
#include <Processors/Formats/Impl/MCAPRecords.h>
#include <Processors/Port.h>

#include <lz4frame.h>
#include <zstd.h>

#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LIMIT_EXCEEDED;
    extern const int LZ4_ENCODER_FAILED;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
    extern const int ZSTD_ENCODER_FAILED;
}

namespace
{

void appendBytes(PODArray<char> & to, std::string_view bytes)
{
    to.insert(bytes.data(), bytes.data() + bytes.size());
}

void appendBytes(String & to, std::string_view bytes)
{
    to.append(bytes);
}

template <typename T, typename Container>
void appendNumber(Container & to, T value)
{
    char bytes[sizeof(T)];
    unalignedStoreLittleEndian<T>(bytes, value);
    appendBytes(to, {bytes, sizeof(T)});
}

/// A string or a map of MCAP has its size in 4 bytes before its bytes.
template <typename Container>
void appendPrefixed(Container & to, std::string_view bytes)
{
    if (bytes.size() > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "A value of {} bytes is too large for an MCAP file", bytes.size());

    appendNumber<UInt32>(to, static_cast<UInt32>(bytes.size()));
    appendBytes(to, bytes);
}

template <typename Container>
void appendRecordHeader(Container & to, MCAPOpcode opcode, UInt64 size)
{
    appendNumber<UInt8>(to, static_cast<UInt8>(opcode));
    appendNumber<UInt64>(to, size);
}

/// A Schema or a Channel record. `fields` are the fields after the id.
template <typename Container>
void appendRecordWithId(Container & to, MCAPOpcode opcode, UInt16 id, std::string_view fields)
{
    appendRecordHeader(to, opcode, sizeof(UInt16) + fields.size());
    appendNumber<UInt16>(to, id);
    appendBytes(to, fields);
}

bool isStringType(const IDataType & type)
{
    return isStringOrFixedString(removeLowCardinality(type));
}

bool isTimeType(const IDataType & type)
{
    return isDateTimeOrDateTime64(type);
}

bool isSequenceType(const IDataType & type)
{
    return isNativeInteger(type);
}

bool isMetadataType(const IDataType & type)
{
    const auto * map = typeid_cast<const DataTypeMap *>(&type);
    return map && isStringType(*map->getKeyType()) && isStringType(*map->getValueType());
}

/// A column of a channel or of a schema. Its values repeat, so a row is handled by the position of its value in `values`.
struct ChannelColumn
{
    ColumnPtr holder;
    const ColumnLowCardinality * column = nullptr;
    const IColumn * values = nullptr;

    void set(ColumnPtr column_)
    {
        holder = std::move(column_);
        column = &assert_cast<const ColumnLowCardinality &>(*holder);
        values = column->getDictionary().getNestedColumn().get();
    }

    [[nodiscard]] UInt64 getPosition(size_t row) const { return column ? column->getIndexAt(row) : 0; }
    [[nodiscard]] std::string_view getValue(size_t row) const { return column ? values->getDataAt(column->getIndexAt(row)) : std::string_view{}; }
};

}

MCAPBlockOutputFormat::MCAPBlockOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & format_settings_)
    : IOutputFormat(std::move(header_), out_)
    , compression([&]
    {
        const auto & method = format_settings_.mcap.output_compression_method;
        if (method == "zstd")
            return Compression::ZSTD;
        if (method == "lz4")
            return Compression::LZ4;
        if (method == "none")
            return Compression::None;
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unknown compression method '{}' of the MCAP output format, it must be 'zstd', 'lz4' or 'none'", method);
    }())
    , chunk_size(format_settings_.mcap.output_chunk_size)
{
    const auto & header = getPort(PortKind::Main).getHeader();

    auto find = [&](const char * name, bool (*is_valid)(const IDataType &), const char * expected) -> std::optional<size_t>
    {
        if (!header.has(name))
            return {};

        const size_t position = header.getPositionByName(name);
        const auto & type = header.getByPosition(position).type;
        if (!is_valid(*type))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column `{}` has the type {}, and the MCAP output format needs {}", name, type->getName(), expected);
        return position;
    };

    auto find_required = [&](const char * name, bool (*is_valid)(const IDataType &), const char * expected)
    {
        const auto position = find(name, is_valid, expected);
        if (!position)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The MCAP output format needs the column `{}`", name);
        return *position;
    };

    topic_position = find_required("topic", isStringType, "a string");
    log_time_position = find_required("log_time", isTimeType, "DateTime or DateTime64");
    data_position = find_required("data", isStringType, "a string");
    publish_time_position = find("publish_time", isTimeType, "DateTime or DateTime64");
    sequence_position = find("sequence", isSequenceType, "an integer");
    message_encoding_position = find("message_encoding", isStringType, "a string");
    schema_name_position = find("schema_name", isStringType, "a string");
    schema_encoding_position = find("schema_encoding", isStringType, "a string");
    schema_data_position = find("schema_data", isStringType, "a string");
    channel_metadata_position = find("channel_metadata", isMetadataType, "a Map of strings");
}

void MCAPBlockOutputFormat::writeBytes(std::string_view bytes)
{
    out.write(bytes.data(), bytes.size());
    offset += bytes.size();
}

void MCAPBlockOutputFormat::writePrefix()
{
    writeBytes(mcap_magic);

    record.clear();
    const String library = String("ClickHouse ") + VERSION_STRING;
    appendRecordHeader(record, MCAPOpcode::Header, 2 * sizeof(UInt32) + library.size());
    /// An empty profile means that the file does not follow the rules of a particular system.
    appendPrefixed(record, "");
    appendPrefixed(record, library);
    writeBytes({record.data(), record.size()});
}

UInt16 MCAPBlockOutputFormat::getSchemaId(std::string_view name, std::string_view encoding, std::string_view data)
{
    /// The id 0 is for a channel without a schema.
    if (name.empty() && encoding.empty() && data.empty())
        return 0;

    String fields;
    appendPrefixed(fields, name);
    appendPrefixed(fields, encoding);
    appendPrefixed(fields, data);

    if (const auto found = schema_ids.find(fields); found != schema_ids.end())
        return found->second;

    if (schemas.size() == std::numeric_limits<UInt16>::max())
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "An MCAP file cannot have more than {} schemas", schemas.size());

    const UInt16 id = static_cast<UInt16>(schemas.size() + 1);
    schemas.reserve(schemas.size() + 1);
    schema_is_written.reserve(schemas.size() + 1);
    const auto inserted = schema_ids.emplace(std::move(fields), id).first;
    schemas.push_back(&inserted->first);
    schema_is_written.push_back(false);
    return id;
}

UInt16 MCAPBlockOutputFormat::getChannelId(
    UInt16 schema_id, std::string_view topic, std::string_view message_encoding, std::string_view metadata)
{
    String fields;
    appendNumber<UInt16>(fields, schema_id);
    appendPrefixed(fields, topic);
    appendPrefixed(fields, message_encoding);
    appendPrefixed(fields, metadata);

    if (const auto found = channel_ids.find(fields); found != channel_ids.end())
        return found->second;

    if (channels.size() == std::numeric_limits<UInt16>::max())
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "An MCAP file cannot have more than {} channels", channels.size());

    const UInt16 id = static_cast<UInt16>(channels.size() + 1);
    channels.reserve(channels.size() + 1);
    schema_of_channel.reserve(channels.size() + 1);
    channel_is_written.reserve(channels.size() + 1);
    channel_message_counts.reserve(channels.size() + 1);
    message_indexes.reserve(channels.size() + 1);
    const auto inserted = channel_ids.emplace(std::move(fields), id).first;
    channels.push_back(&inserted->first);
    schema_of_channel.push_back(schema_id);
    channel_is_written.push_back(false);
    channel_message_counts.push_back(0);
    message_indexes.emplace_back();
    return id;
}

void MCAPBlockOutputFormat::writeMessage(UInt16 channel_id, UInt32 sequence, UInt64 log_time, UInt64 publish_time, std::string_view data)
{
    const size_t channel = channel_id - 1;
    if (!channel_is_written[channel])
    {
        const UInt16 schema_id = schema_of_channel[channel];
        if (schema_id && !schema_is_written[schema_id - 1])
        {
            appendRecordWithId(chunk_records, MCAPOpcode::Schema, schema_id, *schemas[schema_id - 1]);
            schema_is_written[schema_id - 1] = true;
        }
        appendRecordWithId(chunk_records, MCAPOpcode::Channel, channel_id, *channels[channel]);
        channel_is_written[channel] = true;
    }

    if (channels_of_chunk.empty())
    {
        chunk_start_time = log_time;
        chunk_end_time = log_time;
    }
    else
    {
        chunk_start_time = std::min(chunk_start_time, log_time);
        chunk_end_time = std::max(chunk_end_time, log_time);
    }

    auto & entries = message_indexes[channel];
    if (entries.empty())
        channels_of_chunk.push_back(channel_id);
    entries.push_back(MessageIndexEntry{log_time, chunk_records.size()});

    appendRecordHeader(chunk_records, MCAPOpcode::Message, sizeof(UInt16) + sizeof(UInt32) + 2 * sizeof(UInt64) + data.size());
    appendNumber<UInt16>(chunk_records, channel_id);
    appendNumber<UInt32>(chunk_records, sequence);
    appendNumber<UInt64>(chunk_records, log_time);
    appendNumber<UInt64>(chunk_records, publish_time);
    appendBytes(chunk_records, data);

    if (message_count == 0)
    {
        message_start_time = log_time;
        message_end_time = log_time;
    }
    else
    {
        message_start_time = std::min(message_start_time, log_time);
        message_end_time = std::max(message_end_time, log_time);
    }
    ++message_count;
    ++channel_message_counts[channel];

    if (chunk_records.size() >= chunk_size)
        writeChunk();
}

void MCAPBlockOutputFormat::writeChunk()
{
    if (channels_of_chunk.empty())
        return;

    const UInt32 crc = Deflate::crc32(0, chunk_records.data(), chunk_records.size());

    std::string_view compression_name;
    std::string_view records{chunk_records.data(), chunk_records.size()};
    switch (compression)
    {
        case Compression::None:
            break;
        case Compression::ZSTD:
        {
            compression_name = "zstd";
            compressed_records.resize(ZSTD_compressBound(chunk_records.size()));
            const size_t size = ZSTD_compress(
                compressed_records.data(), compressed_records.size(), chunk_records.data(), chunk_records.size(), ZSTD_CLEVEL_DEFAULT);
            if (ZSTD_isError(size))
                throw Exception(ErrorCodes::ZSTD_ENCODER_FAILED, "Cannot compress an MCAP chunk: {}", ZSTD_getErrorName(size));
            records = {compressed_records.data(), size};
            break;
        }
        case Compression::LZ4:
        {
            compression_name = "lz4";
            compressed_records.resize(LZ4F_compressFrameBound(chunk_records.size(), nullptr));
            const size_t size = LZ4F_compressFrame(
                compressed_records.data(), compressed_records.size(), chunk_records.data(), chunk_records.size(), nullptr);
            if (LZ4F_isError(size))
                throw Exception(ErrorCodes::LZ4_ENCODER_FAILED, "Cannot compress an MCAP chunk: {}", LZ4F_getErrorName(size));
            records = {compressed_records.data(), size};
            break;
        }
    }

    ChunkIndex index;
    index.message_start_time = chunk_start_time;
    index.message_end_time = chunk_end_time;
    index.offset = offset;
    index.compressed_size = records.size();
    index.uncompressed_size = chunk_records.size();

    record.clear();
    appendRecordHeader(record, MCAPOpcode::Chunk,
        3 * sizeof(UInt64) + sizeof(UInt32) + sizeof(UInt32) + compression_name.size() + sizeof(UInt64) + records.size());
    appendNumber<UInt64>(record, chunk_start_time);
    appendNumber<UInt64>(record, chunk_end_time);
    appendNumber<UInt64>(record, chunk_records.size());
    appendNumber<UInt32>(record, crc);
    appendPrefixed(record, compression_name);
    appendNumber<UInt64>(record, records.size());
    writeBytes({record.data(), record.size()});
    writeBytes(records);
    index.length = offset - index.offset;

    for (const UInt16 channel_id : channels_of_chunk)
    {
        auto & entries = message_indexes[channel_id - 1];
        const UInt64 entries_size = entries.size() * 2 * sizeof(UInt64);
        if (entries_size > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::LIMIT_EXCEEDED,
                "A chunk of an MCAP file cannot have {} messages of one channel, make `output_format_mcap_chunk_size` less", entries.size());

        index.message_index_offsets.emplace_back(channel_id, offset);

        record.clear();
        appendRecordHeader(record, MCAPOpcode::MessageIndex, sizeof(UInt16) + sizeof(UInt32) + entries_size);
        appendNumber<UInt16>(record, channel_id);
        appendNumber<UInt32>(record, static_cast<UInt32>(entries_size));
        for (const auto & entry : entries)
        {
            appendNumber<UInt64>(record, entry.log_time);
            appendNumber<UInt64>(record, entry.offset);
        }
        writeBytes({record.data(), record.size()});
        entries.clear();
    }
    index.message_index_length = offset - index.offset - index.length;

    chunk_indexes.push_back(std::move(index));
    channels_of_chunk.clear();
    chunk_records.clear();
}

void MCAPBlockOutputFormat::consume(Chunk chunk)
{
    const size_t num_rows = chunk.getNumRows();
    if (num_rows == 0)
        return;

    const auto & header = getPort(PortKind::Main).getHeader();
    const auto & columns = chunk.getColumns();

    static const DataTypePtr string_type = make_intrusive<DataTypeString>();
    static const DataTypePtr channel_string_type = make_intrusive<DataTypeLowCardinality>(string_type);
    static const DataTypePtr time_type = make_intrusive<DataTypeDateTime64>(9);
    static const DataTypePtr sequence_type = make_intrusive<DataTypeUInt32>();
    static const DataTypePtr metadata_type = make_intrusive<DataTypeMap>(channel_string_type, channel_string_type);

    auto cast = [&](size_t position, const DataTypePtr & type)
    {
        const auto & column = header.getByPosition(position);
        return castColumn({columns[position], column.type, column.name}, type);
    };

    const ColumnPtr data_holder = cast(data_position, string_type);
    const IColumn & data = *data_holder;

    const ColumnPtr log_time_holder = cast(log_time_position, time_type);
    const auto & log_times = assert_cast<const ColumnDecimal<DateTime64> &>(*log_time_holder).getData();
    const ColumnPtr publish_time_holder = publish_time_position ? cast(*publish_time_position, time_type) : log_time_holder;
    const auto & publish_times = assert_cast<const ColumnDecimal<DateTime64> &>(*publish_time_holder).getData();

    const ColumnPtr sequence_holder = sequence_position ? cast(*sequence_position, sequence_type) : nullptr;
    const auto * sequences = sequence_holder ? &assert_cast<const ColumnUInt32 &>(*sequence_holder) : nullptr;

    ChannelColumn topic;
    topic.set(cast(topic_position, channel_string_type));
    std::array<ChannelColumn, 4> optional_columns;
    const std::array<std::optional<size_t>, 4> optional_positions{
        message_encoding_position, schema_name_position, schema_encoding_position, schema_data_position};
    for (size_t i = 0; i < optional_columns.size(); ++i)
        if (optional_positions[i])
            optional_columns[i].set(cast(*optional_positions[i], channel_string_type));
    const auto & [message_encoding, schema_name, schema_encoding, schema_data] = optional_columns;

    const ColumnPtr metadata_holder = channel_metadata_position ? cast(*channel_metadata_position, metadata_type) : nullptr;
    const ColumnMap * metadata_column = metadata_holder ? &assert_cast<const ColumnMap &>(*metadata_holder) : nullptr;
    ChannelColumn metadata_keys;
    ChannelColumn metadata_values;
    if (metadata_column)
    {
        metadata_keys.set(metadata_column->getNestedData().getColumnPtr(0));
        metadata_values.set(metadata_column->getNestedData().getColumnPtr(1));
    }

    auto get_time = [](DateTime64 time, const char * name)
    {
        if (time.value < 0)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                "The MCAP output format cannot write a `{}` before the year 1970, it is {} nanoseconds", name, time.value);
        return static_cast<UInt64>(time.value);
    };

    /// The channel of each combination of the positions of the values in this block.
    UnorderedMapWithMemoryTracking<String, UInt16> channel_by_positions;
    String positions;
    String previous_positions;
    String metadata;
    UInt16 channel_id = 0;

    for (size_t row = 0; row < num_rows; ++row)
    {
        positions.clear();
        appendNumber<UInt64>(positions, topic.getPosition(row));
        for (const auto & column : optional_columns)
            appendNumber<UInt64>(positions, column.getPosition(row));

        size_t metadata_begin = 0;
        size_t metadata_end = 0;
        if (metadata_column)
        {
            const auto & offsets = metadata_column->getNestedColumn().getOffsets();
            metadata_begin = row ? offsets[row - 1] : 0;
            metadata_end = offsets[row];
            for (size_t i = metadata_begin; i < metadata_end; ++i)
            {
                appendNumber<UInt64>(positions, metadata_keys.getPosition(i));
                appendNumber<UInt64>(positions, metadata_values.getPosition(i));
            }
        }

        if (row == 0 || positions != previous_positions)
        {
            auto found = channel_by_positions.find(positions);
            if (found == channel_by_positions.end())
            {
                metadata.clear();
                for (size_t i = metadata_begin; i < metadata_end; ++i)
                {
                    appendPrefixed(metadata, metadata_keys.getValue(i));
                    appendPrefixed(metadata, metadata_values.getValue(i));
                }

                const UInt16 schema_id = getSchemaId(schema_name.getValue(row), schema_encoding.getValue(row), schema_data.getValue(row));
                const UInt16 id = getChannelId(schema_id, topic.getValue(row), message_encoding.getValue(row), metadata);
                found = channel_by_positions.emplace(positions, id).first;
            }
            channel_id = found->second;
            std::swap(positions, previous_positions);
        }

        writeMessage(
            channel_id,
            sequences ? sequences->getElement(row) : 0,
            get_time(log_times[row], "log_time"),
            get_time(publish_times[row], "publish_time"),
            data.getDataAt(row));
    }
}

void MCAPBlockOutputFormat::finalizeImpl()
{
    writeChunk();

    record.clear();
    appendRecordHeader(record, MCAPOpcode::DataEnd, sizeof(UInt32));
    /// Zero means that the checksum of the data section is not calculated. Every chunk has its own checksum.
    appendNumber<UInt32>(record, 0);
    writeBytes({record.data(), record.size()});

    const UInt64 summary_start = offset;
    UInt32 summary_crc = 0;
    auto write_summary_record = [&]
    {
        summary_crc = Deflate::crc32(summary_crc, record.data(), record.size());
        writeBytes({record.data(), record.size()});
    };

    struct Group
    {
        MCAPOpcode opcode{};
        UInt64 start = 0;
        UInt64 length = 0;
    };
    VectorWithMemoryTracking<Group> groups;
    UInt64 group_start = offset;
    auto end_group = [&](MCAPOpcode opcode)
    {
        if (offset != group_start)
            groups.push_back({opcode, group_start, offset - group_start});
        group_start = offset;
    };

    for (size_t i = 0; i < schemas.size(); ++i)
    {
        record.clear();
        appendRecordWithId(record, MCAPOpcode::Schema, static_cast<UInt16>(i + 1), *schemas[i]);
        write_summary_record();
    }
    end_group(MCAPOpcode::Schema);

    for (size_t i = 0; i < channels.size(); ++i)
    {
        record.clear();
        appendRecordWithId(record, MCAPOpcode::Channel, static_cast<UInt16>(i + 1), *channels[i]);
        write_summary_record();
    }
    end_group(MCAPOpcode::Channel);

    const UInt64 counts_size = channels.size() * (sizeof(UInt16) + sizeof(UInt64));
    record.clear();
    appendRecordHeader(record, MCAPOpcode::Statistics, 3 * sizeof(UInt64) + sizeof(UInt16) + 5 * sizeof(UInt32) + counts_size);
    appendNumber<UInt64>(record, message_count);
    appendNumber<UInt16>(record, static_cast<UInt16>(schemas.size()));
    appendNumber<UInt32>(record, static_cast<UInt32>(channels.size()));
    /// The numbers of attachments and of metadata records.
    appendNumber<UInt32>(record, 0);
    appendNumber<UInt32>(record, 0);
    appendNumber<UInt32>(record, static_cast<UInt32>(chunk_indexes.size()));
    appendNumber<UInt64>(record, message_start_time);
    appendNumber<UInt64>(record, message_end_time);
    appendNumber<UInt32>(record, static_cast<UInt32>(counts_size));
    for (size_t i = 0; i < channels.size(); ++i)
    {
        appendNumber<UInt16>(record, static_cast<UInt16>(i + 1));
        appendNumber<UInt64>(record, channel_message_counts[i]);
    }
    write_summary_record();
    end_group(MCAPOpcode::Statistics);

    for (const auto & index : chunk_indexes)
    {
        const std::string_view compression_name
            = compression == Compression::ZSTD ? "zstd" : (compression == Compression::LZ4 ? "lz4" : "");
        const UInt64 offsets_size = index.message_index_offsets.size() * (sizeof(UInt16) + sizeof(UInt64));

        record.clear();
        appendRecordHeader(record, MCAPOpcode::ChunkIndex, 7 * sizeof(UInt64) + 2 * sizeof(UInt32) + offsets_size + compression_name.size());
        appendNumber<UInt64>(record, index.message_start_time);
        appendNumber<UInt64>(record, index.message_end_time);
        appendNumber<UInt64>(record, index.offset);
        appendNumber<UInt64>(record, index.length);
        appendNumber<UInt32>(record, static_cast<UInt32>(offsets_size));
        for (const auto & [channel_id, message_index_offset] : index.message_index_offsets)
        {
            appendNumber<UInt16>(record, channel_id);
            appendNumber<UInt64>(record, message_index_offset);
        }
        appendNumber<UInt64>(record, index.message_index_length);
        appendPrefixed(record, compression_name);
        appendNumber<UInt64>(record, index.compressed_size);
        appendNumber<UInt64>(record, index.uncompressed_size);
        write_summary_record();
    }
    end_group(MCAPOpcode::ChunkIndex);

    const UInt64 summary_offset_start = offset;
    for (const auto & group : groups)
    {
        record.clear();
        appendRecordHeader(record, MCAPOpcode::SummaryOffset, sizeof(UInt8) + 2 * sizeof(UInt64));
        appendNumber<UInt8>(record, static_cast<UInt8>(group.opcode));
        appendNumber<UInt64>(record, group.start);
        appendNumber<UInt64>(record, group.length);
        write_summary_record();
    }

    record.clear();
    appendRecordHeader(record, MCAPOpcode::Footer, 2 * sizeof(UInt64) + sizeof(UInt32));
    appendNumber<UInt64>(record, summary_start);
    appendNumber<UInt64>(record, summary_offset_start);
    /// The checksum covers the summary section and the Footer record up to this field.
    summary_crc = Deflate::crc32(summary_crc, record.data(), record.size());
    appendNumber<UInt32>(record, summary_crc);
    writeBytes({record.data(), record.size()});

    writeBytes(mcap_magic);
}

void MCAPBlockOutputFormat::resetFormatterImpl()
{
    offset = 0;
    schemas.clear();
    channels.clear();
    schema_ids.clear();
    channel_ids.clear();
    schema_of_channel.clear();
    schema_is_written.clear();
    channel_is_written.clear();
    channel_message_counts.clear();
    chunk_indexes.clear();
    message_count = 0;
    message_start_time = 0;
    message_end_time = 0;
    chunk_records.clear();
    message_indexes.clear();
    channels_of_chunk.clear();
}

void registerOutputFormatMCAP(FormatFactory & factory);
void registerOutputFormatMCAP(FormatFactory & factory)
{
    factory.registerOutputFormat(
        "MCAP",
        [](WriteBuffer & buf, const Block & sample, const FormatSettings & settings, FormatFilterInfoPtr) -> OutputFormatPtr
        {
            return std::make_shared<MCAPBlockOutputFormat>(buf, std::make_shared<const Block>(sample), settings);
        });
    factory.markFormatHasNoAppendSupport("MCAP");
    factory.markOutputFormatNotTTYFriendly("MCAP");
    factory.setContentType("MCAP", "application/octet-stream");
}

}
