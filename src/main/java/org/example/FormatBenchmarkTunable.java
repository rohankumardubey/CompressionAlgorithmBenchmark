package org.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.MapColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.zip.GZIPOutputStream;
import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream;
import org.tukaani.xz.XZOutputStream;
import org.tukaani.xz.LZMA2Options;

public class FormatBenchmarkTunable {

    // ---- Tunables ----
    static final int NUM_ROWS = 1000;
    static final int NUM_COLUMNS = 500; // only for synthetic JSON generation
    static final String OUTPUT_DIR = "target/compressed/";
    static final String JSON_FILE = OUTPUT_DIR + "data.json";

    // Parquet tuning (apples-to-apples)
    static final long PARQUET_ROW_GROUP_SIZE = 128L * 1024 * 1024;
    static final int PARQUET_PAGE_SIZE = 1 * 1024 * 1024;
    static final boolean PARQUET_DICT_ENCODING = true;

    static class Result {
        String name;
        double sizeMB;
        double timeSec;
        double savingsPercent;
        double compressionRatio;

        Result(String name, double sizeMB, double timeSec) {
            this.name = name;
            this.sizeMB = sizeMB;
            this.timeSec = timeSec;
        }
    }

    public static void main(String[] args) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        cleanOutputDir();

        // ---------- Generate JSON lines (used for value) ----------
        System.out.println("🚀 Generating JSON...");
        long t1 = System.currentTimeMillis();
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(JSON_FILE), 1 << 20)) {
            for (int i = 0; i < NUM_ROWS; i++) {
                ObjectNode node = mapper.createObjectNode();
                for (int j = 0; j < NUM_COLUMNS; j++) {
                    node.put("key" + j, "value_" + i + "_" + j);
                }
                writer.write(mapper.writeValueAsString(node));
                writer.newLine();
            }
        }
        long t2 = System.currentTimeMillis();
        double jsonSizeMB = new File(JSON_FILE).length() / (1024.0 * 1024.0);
        List<Result> results = new ArrayList<>();
        results.add(new Result("data.json", jsonSizeMB, (t2 - t1) / 1000.0));
        System.out.println("✔ JSON generated");

        // ---------- PSN RAW-like schemas ----------
        Schema avroSchema = avroPsnRawSchema();
        TypeDescription orcSchema = orcPsnRawSchema();

        // ---------- Raw JSON compressions (requested: GZ / XZ / BZ2) ----------
        compressRaw(results,
                "data.json.gz",
                () -> new GZIPOutputStream(new BufferedOutputStream(new FileOutputStream(OUTPUT_DIR + "data.json.gz"), 1 << 20), 1 << 20),
                "GZIP level 6");
        compressRaw(results,
                "data.json.xz",
                () -> new XZOutputStream(new BufferedOutputStream(new FileOutputStream(OUTPUT_DIR + "data.json.xz"), 1 << 20), new LZMA2Options(6)),
                "XZ preset 6");
        compressRaw(results,
                "data.json.bz2",
                () -> new BZip2CompressorOutputStream(new BufferedOutputStream(new FileOutputStream(OUTPUT_DIR + "data.json.bz2"), 1 << 20), 9),
                "BZIP2 level 9");

        // ---------- Parquet FS config (disable CRC, use raw local) ----------
        Configuration pqConf = new Configuration();
        pqConf.set("fs.defaultFS", "file:///");
        pqConf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        pqConf.setBoolean("fs.file.impl.disable.cache", true);

        // ---------- Avro (PSN RAW schema) ----------
        compressAvro(results, avroSchema, CodecFactory.snappyCodec(),   "data.avro.snappy");
        compressAvro(results, avroSchema, CodecFactory.deflateCodec(6), "data.avro.deflate");
        compressAvro(results, avroSchema, CodecFactory.bzip2Codec(),    "data.avro.bzip2");
        try {
            compressAvro(results, avroSchema, CodecFactory.xzCodec(6),  "data.avro.xz");
        } catch (Throwable e) {
            System.out.println("❌ Avro XZ failed: " + e.getMessage());
        }

        // ---------- Parquet via Avro (PSN RAW schema) ----------
        compressParquet(results, avroSchema, pqConf, CompressionCodecName.SNAPPY,        "data.parquet.snappy");
        compressParquet(results, avroSchema, pqConf, CompressionCodecName.GZIP,          "data.parquet.gzip");
        compressParquet(results, avroSchema, pqConf, CompressionCodecName.ZSTD,          "data.parquet.zstd");
        compressParquet(results, avroSchema, pqConf, CompressionCodecName.UNCOMPRESSED,  "data.parquet.uncompressed");

        // ---------- ORC (PSN RAW schema) ----------
        compressORC(results, orcSchema, CompressionKind.SNAPPY, "data.orc.snappy");
        compressORC(results, orcSchema, CompressionKind.ZLIB,   "data.orc.zlib");
        try {
            compressORC(results, orcSchema, CompressionKind.ZSTD,   "data.orc.zstd");
        } catch (Throwable e) {
            System.out.println("❌ ORC ZSTD failed: " + e.getMessage());
        }
        try {
            compressORC(results, orcSchema, CompressionKind.LZ4,    "data.orc.lz4");
        } catch (Throwable e) {
            System.out.println("❌ ORC LZ4 failed: " + e.getMessage());
        }
        compressORC(results, orcSchema, CompressionKind.NONE,   "data.orc.none");

        // ---------- Compute and report ----------
        for (Result r : results) {
            r.savingsPercent = 100.0 - ((r.sizeMB / jsonSizeMB) * 100);
            r.compressionRatio = jsonSizeMB / r.sizeMB;
        }
        results.sort(Comparator.comparingDouble(r -> -r.savingsPercent));

        System.out.println("\n📊 File Size Report:");
        System.out.printf("%-30s %-8s %-10s %-8s %-10s\n", "Name", "Size", "Savings", "Ratio", "Time");
        for (Result r : results) {
            System.out.printf("✔ %-27s : %6.2f MB  %6.1f%%   %6.2fx   %6.2f sec\n",
                    r.name, r.sizeMB, r.savingsPercent, r.compressionRatio, r.timeSec);
        }
    }

    // ---------------------- Schemas ----------------------

    // Avro: partition:int, offset:long, timestamp:long, timestamp_type:int,
    // headers:map<bytes>, key:bytes, value:bytes
    static Schema avroPsnRawSchema() {
        Schema intT = Schema.create(Schema.Type.INT);
        Schema longT = Schema.create(Schema.Type.LONG);
        Schema bytesT = Schema.create(Schema.Type.BYTES);
        Schema mapBytesT = Schema.createMap(bytesT);

        List<Schema.Field> fields = new ArrayList<>();
        fields.add(new Schema.Field("partition", intT, null, (Object) null));
        fields.add(new Schema.Field("offset", longT, null, (Object) null));
        fields.add(new Schema.Field("timestamp", longT, null, (Object) null));
        fields.add(new Schema.Field("timestamp_type", intT, null, (Object) null));
        fields.add(new Schema.Field("headers", mapBytesT, null, (Object) null));
        fields.add(new Schema.Field("key", bytesT, null, (Object) null));
        fields.add(new Schema.Field("value", bytesT, null, (Object) null));

        Schema schema = Schema.createRecord("PsnRawRecord", null, null, false);
        schema.setFields(fields);
        return schema;
    }

    // ORC: struct<partition:int, offset:bigint, timestamp:bigint, timestamp_type:int,
    //              headers:map<string,binary>, key:binary, value:binary>
    static TypeDescription orcPsnRawSchema() {
        return TypeDescription.createStruct()
                .addField("partition", TypeDescription.createInt())
                .addField("offset", TypeDescription.createLong())
                .addField("timestamp", TypeDescription.createLong())
                .addField("timestamp_type", TypeDescription.createInt())
                .addField("headers",
                        TypeDescription.createMap(
                                TypeDescription.createString(),
                                TypeDescription.createBinary()))
                .addField("key", TypeDescription.createBinary())
                .addField("value", TypeDescription.createBinary());
    }

    // ---------------------- Writers ----------------------

    static void compressAvro(List<Result> results, Schema schema, CodecFactory codec, String filename) {
        System.out.println("📦 Avro + " + codec);
        long start = System.currentTimeMillis();
        File out = new File(OUTPUT_DIR + filename);
        long baseTs = System.currentTimeMillis();

        try (BufferedReader reader = new BufferedReader(new FileReader(JSON_FILE), 1 << 20)) {
            GenericDatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(schema);
            DataFileWriter<GenericRecord> dataFileWriter = new DataFileWriter<>(datumWriter);
            dataFileWriter.setCodec(codec);
            dataFileWriter.setSyncInterval(1 << 20); // bigger blocks for throughput
            dataFileWriter.create(schema, out);

            String line;
            long i = 0L;
            while ((line = reader.readLine()) != null) {
                GenericRecord rec = new GenericData.Record(schema);
                rec.put("partition", (int)(i % 16));
                rec.put("offset", i);
                rec.put("timestamp", baseTs + i);
                rec.put("timestamp_type", 0);

                // Empty headers map (drift-safe)
                rec.put("headers", Collections.emptyMap());

                // key + value as bytes
                rec.put("key", ByteBuffer.wrap(("key-" + i).getBytes(StandardCharsets.UTF_8)));
                rec.put("value", ByteBuffer.wrap(line.getBytes(StandardCharsets.UTF_8)));

                dataFileWriter.append(rec);
                i++;
            }
            dataFileWriter.close();
            long end = System.currentTimeMillis();
            results.add(new Result(filename, out.length() / (1024.0 * 1024.0), (end - start) / 1000.0));
        } catch (Exception e) {
            System.out.println("❌ Avro " + filename + " failed: " + e.getMessage());
        }
    }

    static void compressParquet(List<Result> results, Schema avroSchema, Configuration conf,
                                CompressionCodecName codec, String filename) {
        try {
            System.out.println("📦 Parquet + " + codec.name());
            long start = System.currentTimeMillis();
            Path path = new Path(OUTPUT_DIR + filename);

            ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(path)
                    .withSchema(avroSchema)
                    .withCompressionCodec(codec)
                    .withRowGroupSize(PARQUET_ROW_GROUP_SIZE)
                    .withPageSize(PARQUET_PAGE_SIZE)
                    .withDictionaryEncoding(PARQUET_DICT_ENCODING)
                    .withConf(conf)
                    .build();

            String line;
            long i = 0L;
            long baseTs = System.currentTimeMillis();
            try (BufferedReader reader = new BufferedReader(new FileReader(JSON_FILE), 1 << 20)) {
                while ((line = reader.readLine()) != null) {
                    GenericRecord rec = new GenericData.Record(avroSchema);
                    rec.put("partition", (int)(i % 16));
                    rec.put("offset", i);
                    rec.put("timestamp", baseTs + i);
                    rec.put("timestamp_type", 0);
                    rec.put("headers", Collections.emptyMap());
                    rec.put("key", ByteBuffer.wrap(("key-" + i).getBytes(StandardCharsets.UTF_8)));
                    rec.put("value", ByteBuffer.wrap(line.getBytes(StandardCharsets.UTF_8)));
                    writer.write(rec);
                    i++;
                }
            }
            writer.close();
            long end = System.currentTimeMillis();
            results.add(new Result(filename, new File(OUTPUT_DIR + filename).length() / (1024.0 * 1024.0), (end - start) / 1000.0));
        } catch (Throwable e) {
            System.out.println("❌ Parquet " + codec.name() + " failed: " + e.getMessage());
        }
    }

    static void compressORC(List<Result> results, TypeDescription schema,
                            CompressionKind codec, String filename) {
        try {
            System.out.println("📦 ORC + " + codec.name());
            long start = System.currentTimeMillis();

            Configuration conf = new Configuration();
            conf.set("fs.defaultFS", "file:///");
            conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
            conf.setBoolean("fs.file.impl.disable.cache", true);

            Path path = new Path(OUTPUT_DIR + filename);
            Writer writer = OrcFile.createWriter(path, OrcFile.writerOptions(conf).setSchema(schema).compress(codec));

            VectorizedRowBatch batch = schema.createRowBatch();

            LongColumnVector colPartition = (LongColumnVector) batch.cols[0];
            LongColumnVector colOffset = (LongColumnVector) batch.cols[1];
            LongColumnVector colTimestamp = (LongColumnVector) batch.cols[2];
            LongColumnVector colTimestampType = (LongColumnVector) batch.cols[3];
            MapColumnVector colHeaders = (MapColumnVector) batch.cols[4];
            BytesColumnVector colKey = (BytesColumnVector) batch.cols[5];
            BytesColumnVector colValue = (BytesColumnVector) batch.cols[6];

            long baseTs = System.currentTimeMillis();
            long i = 0L;
            try (BufferedReader reader = new BufferedReader(new FileReader(JSON_FILE), 1 << 20)) {
                String line;
                long elementsSoFar = 0; // empty maps
                while ((line = reader.readLine()) != null) {
                    if (batch.size == batch.getMaxSize()) {
                        writer.addRowBatch(batch);
                        batch.reset();
                    }
                    int r = batch.size++;

                    colPartition.vector[r] = (int)(i % 16);
                    colOffset.vector[r] = i;
                    colTimestamp.vector[r] = baseTs + i;
                    colTimestampType.vector[r] = 0;

                    // headers: empty
                    colHeaders.offsets[r] = elementsSoFar;
                    colHeaders.lengths[r] = 0;

                    colKey.setVal(r, ("key-" + i).getBytes(StandardCharsets.UTF_8));
                    colValue.setVal(r, line.getBytes(StandardCharsets.UTF_8));
                    i++;
                }
                if (batch.size > 0) writer.addRowBatch(batch);
            }

            writer.close();
            long end = System.currentTimeMillis();
            results.add(new Result(filename, new File(OUTPUT_DIR + filename).length() / (1024.0 * 1024.0), (end - start) / 1000.0));
        } catch (Throwable e) {
            System.out.println("❌ ORC " + codec.name() + " failed: " + e.getMessage());
        }
    }

    // ---------------------- Raw JSON compressors ----------------------

    interface OSupplier { OutputStream get() throws IOException; }

    static void compressRaw(List<Result> results, String fileName, OSupplier supplier, String label) {
        System.out.println("📦 Raw JSON + " + label);
        long start = System.currentTimeMillis();
        File out = new File(OUTPUT_DIR + fileName);
        try (BufferedInputStream in = new BufferedInputStream(new FileInputStream(JSON_FILE), 1 << 20);
             OutputStream os = supplier.get()) {
            in.transferTo(os);
        } catch (Exception e) {
            System.out.println("❌ Raw " + fileName + " failed: " + e.getMessage());
            return;
        }
        long end = System.currentTimeMillis();
        results.add(new Result(fileName, out.length() / (1024.0 * 1024.0), (end - start) / 1000.0));
    }

    // ---------------------- Utils ----------------------

    static void cleanOutputDir() {
        File dir = new File(OUTPUT_DIR);
        if (dir.exists()) {
            for (File file : Objects.requireNonNull(dir.listFiles())) {
                if (!file.delete()) {
                    System.err.println("❌ Failed to delete " + file.getAbsolutePath());
                }
            }
            System.out.println("🧹 Cleared output directory.");
        } else {
            dir.mkdirs();
            System.out.println("📁 Created output directory.");
        }
    }
}
