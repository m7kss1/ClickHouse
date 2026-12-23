#pragma once

#include <Common/PODArray.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/IOutputFormat.h>

#include <optional>

namespace DB
{

/// Writes an MCAP file with one message per row. A channel of the file is a distinct combination of the values of the
/// columns of a channel and of its schema.
class MCAPBlockOutputFormat final : public IOutputFormat
{
public:
    MCAPBlockOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & format_settings_);

    String getName() const override { return "MCAPBlockOutputFormat"; }

private:
    enum class Compression : UInt8
    {
        None,
        ZSTD,
        LZ4,
    };

    struct MessageIndexEntry
    {
        UInt64 log_time = 0;
        /// From the start of the records of the chunk.
        UInt64 offset = 0;
    };

    struct ChunkIndex
    {
        UInt64 message_start_time = 0;
        UInt64 message_end_time = 0;
        UInt64 offset = 0;
        UInt64 length = 0;
        UInt64 message_index_length = 0;
        UInt64 compressed_size = 0;
        UInt64 uncompressed_size = 0;
        /// The channel and the offset in the file of each Message Index record of the chunk.
        VectorWithMemoryTracking<std::pair<UInt16, UInt64>> message_index_offsets;
    };

    const Compression compression;
    const UInt64 chunk_size;

    size_t topic_position = 0;
    size_t log_time_position = 0;
    size_t data_position = 0;
    std::optional<size_t> publish_time_position;
    std::optional<size_t> sequence_position;
    std::optional<size_t> message_encoding_position;
    std::optional<size_t> schema_name_position;
    std::optional<size_t> schema_encoding_position;
    std::optional<size_t> schema_data_position;
    std::optional<size_t> channel_metadata_position;

    /// The number of bytes of the file that are written.
    UInt64 offset = 0;

    /// The ids of the Schema and Channel records by their fields after the id.
    UnorderedMapWithMemoryTracking<String, UInt16> schema_ids;
    UnorderedMapWithMemoryTracking<String, UInt16> channel_ids;
    /// The fields of each record, which are the keys of the maps above. The id of a record is its position plus one.
    VectorWithMemoryTracking<const String *> schemas;
    VectorWithMemoryTracking<const String *> channels;
    VectorWithMemoryTracking<UInt16> schema_of_channel;
    /// Whether the record is already in a chunk. It is there before the first message that uses it.
    VectorWithMemoryTracking<UInt8> schema_is_written;
    VectorWithMemoryTracking<UInt8> channel_is_written;
    VectorWithMemoryTracking<UInt64> channel_message_counts;

    VectorWithMemoryTracking<ChunkIndex> chunk_indexes;
    UInt64 message_count = 0;
    UInt64 message_start_time = 0;
    UInt64 message_end_time = 0;

    /// The records of the chunk that is not written yet, without compression.
    PODArray<char> chunk_records;
    UInt64 chunk_start_time = 0;
    UInt64 chunk_end_time = 0;
    /// The entries of the chunk for each channel, and the channels that have entries.
    VectorWithMemoryTracking<PODArray<MessageIndexEntry>> message_indexes;
    VectorWithMemoryTracking<UInt16> channels_of_chunk;

    PODArray<char> compressed_records;
    PODArray<char> record;

    void writePrefix() override;
    void consume(Chunk chunk) override;
    void finalizeImpl() override;
    void resetFormatterImpl() override;

    UInt16 getSchemaId(std::string_view name, std::string_view encoding, std::string_view data);
    UInt16 getChannelId(UInt16 schema_id, std::string_view topic, std::string_view message_encoding, std::string_view metadata);
    void writeMessage(UInt16 channel_id, UInt32 sequence, UInt64 log_time, UInt64 publish_time, std::string_view data);
    void writeChunk();
    void writeBytes(std::string_view bytes);
};

}
