package org.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.exec.vector.*;
import org.apache.orc.*;
import org.apache.orc.Writer;
import org.apache.orc.Reader;
import org.apache.orc.RecordReader;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import com.github.luben.zstd.ZstdOutputStream;
import com.github.luben.zstd.ZstdInputStream;
import org.xerial.snappy.SnappyOutputStream;
import org.xerial.snappy.SnappyInputStream;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorInputStream;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorOutputStream;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorOutputStream.Parameters;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorOutputStream.BlockSize;


import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.Base64;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;

import org.apache.commons.compress.compressors.gzip.GzipCompressorOutputStream;
import org.apache.commons.compress.compressors.gzip.GzipParameters;
import org.apache.commons.compress.compressors.bzip2.BZip2CompressorInputStream;
import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream;
import org.tukaani.xz.XZInputStream;
import org.tukaani.xz.XZOutputStream;
import org.tukaani.xz.LZMA2Options;

public class FormatBenchmarkAllSchemaValidator {

    // Tunables paramaters
    static final int NUM_ROWS = 1000;                      // rows count to generate
    static final String OUT_DIR = "target/compressed/";       // compressed outputs
    static final String DEC_DIR = "target/decompress/";       // decompressed outputs
    static final String PSN_JSON = OUT_DIR + "data.psn.json"; // baseline NDJSON (PSN RAW envelope)

    // Header payload knobs (adds realistic size to headers)
    static final int HEADERS_PER_ROW = 8;
    static final int HEADER_VALUE_SIZE = 64; // bytes per header value

    // "Value" payload generator (fixed width synthetic body)
    static final int VALUE_FIELDS = 100; // fields in the value JSON

    // Compression levels (currently max; adjust as neded)
    static final int GZIP_LEVEL = Deflater.DEFAULT_COMPRESSION; // 9
    static final int BZIP2_BLOCK_SIZE = 9;                   // 1..9
    static final int XZ_PRESET = 9;                          // 0..9
    static final int AVRO_DEFLATE_LEVEL = 9;                 // 0..9
    static final int AVRO_XZ_PRESET = 9;                     // 0..9
    static final int ZSTD_LEVEL = 3; // Zstd 1..22 (19 is very high, good for max compression)


    // Parquet tuning
    static final long PARQUET_ROW_GROUP_SIZE = 128L * 1024 * 1024;
    static final int PARQUET_PAGE_SIZE = 1 * 1024 * 1024;
    static final boolean PARQUET_DICT_ENCODING = true;
    static final int PARQUET_ZSTD_LEVEL = 19; // hint; many builds honor this

    // IO buffer
    static final int IO_BUF = 1 << 20; // 1 MiB

    // Compress Report POJO
    static class CompResult {
        String name;
        double sizeMB;
        double timeSec;
        double savingsPercent;
        double compressionRatio;

        CompResult(String name, double sizeMB, double timeSec) {
            this.name = name;
            this.sizeMB = sizeMB;
            this.timeSec = timeSec;
        }
    }

    // Decompress Report POJO
    static class DecompResult {
        String name;
        long rows;
        double outSizeMB;
        double timeSec;

        DecompResult(String name, long rows, double outSizeMB, double timeSec) {
            this.name = name;
            this.rows = rows;
            this.outSizeMB = outSizeMB;
            this.timeSec = timeSec;
        }
    }

    public static void main(String[] args) throws Exception {
        ObjectMapper mapper = new ObjectMapper();

        // Clean dirs
        // My Mac is struggling here due to shitty one-drive
        // daemon kicking for sync or cloud upload
        cleanDir(OUT_DIR);
        cleanDir(DEC_DIR);
        System.out.println("+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++");

        // Generate PSN NDJSON baseline data
        System.out.println("Generating data.psn.json (NDJSON PSN RAW envelope)...");
        double psnJsonTime = generatePsnEnvelope(mapper, PSN_JSON, NUM_ROWS);
        double psnJsonMB = fileMB(PSN_JSON);
        System.out.printf("data.psn.json (%.2f MB) built in %.2f sec%n", psnJsonMB, psnJsonTime);
        System.out.println("+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++");

        // Compression the raw PSN data
        List<CompResult> comp = new ArrayList<>();
        comp.add(new CompResult("data.psn.json", psnJsonMB, psnJsonTime));

        // Raw JSON compressors (on PSN NDJSON)
        compressRaw(PSN_JSON, "data.psn.json.gz", () -> {
            GzipParameters p = new GzipParameters();
            p.setCompressionLevel(GZIP_LEVEL);
            return new GzipCompressorOutputStream(buffOut(OUT_DIR + "data.psn.json.gz"), p);
        }, "GZIP-" + GZIP_LEVEL, comp);

        compressRaw(PSN_JSON, "data.psn.json.xz", () ->
                        new XZOutputStream(buffOut(OUT_DIR + "data.psn.json.xz"), new LZMA2Options(XZ_PRESET)),
                "XZ-" + XZ_PRESET, comp);

        compressRaw(PSN_JSON, "data.psn.json.bz2", () ->
                        new BZip2CompressorOutputStream(buffOut(OUT_DIR + "data.psn.json.bz2"), BZIP2_BLOCK_SIZE),
                "BZIP2-" + BZIP2_BLOCK_SIZE, comp);

        compressRaw(PSN_JSON, "data.psn.json.zst", () -> {
            ZstdOutputStream zos = new ZstdOutputStream(buffOut(OUT_DIR + "data.psn.json.zst"));
            zos.setLevel(ZSTD_LEVEL);
            return zos;
        }, "ZSTD-" + ZSTD_LEVEL, comp);

        compressRaw(PSN_JSON, "data.psn.json.snappy", () ->
                        new SnappyOutputStream(buffOut(OUT_DIR + "data.psn.json.snappy")),
                "SNAPPY", comp);

        compressRaw(PSN_JSON, "data.psn.json.lz4", () -> {
            Parameters params = new Parameters(
                    BlockSize.M4,  // 4MB blocks (largest)
                    false,         // withBlockChecksum (disable)
                    false,         // withContentChecksum (disable)  <-- avoids XXHash32
                    false         // withContentSize// withPresetDictionary
            );
            return new FramedLZ4CompressorOutputStream(
                    buffOut(OUT_DIR + "data.psn.json.lz4"), params
            );
        }, "LZ4", comp);


        // Avro / Parquet / ORC from PSN JSON (decode base64)
        Schema avroSchema = avroPsnRawSchema();
        TypeDescription orcSchema = orcPsnRawSchema();

        // Parquet FS conf
        Configuration pqConf = new Configuration();
        pqConf.set("fs.defaultFS", "file:///");
        pqConf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        pqConf.setBoolean("fs.file.impl.disable.cache", true);
        pqConf.setInt("parquet.compression.codec.zstd.level", PARQUET_ZSTD_LEVEL);

        // Avro
        compressAvroFromPsnJson(mapper, PSN_JSON, avroSchema, CodecFactory.snappyCodec(), "data.avro.snappy", comp);
        compressAvroFromPsnJson(mapper, PSN_JSON, avroSchema, CodecFactory.deflateCodec(AVRO_DEFLATE_LEVEL), "data.avro.deflate-" + AVRO_DEFLATE_LEVEL, comp);
        compressAvroFromPsnJson(mapper, PSN_JSON, avroSchema, CodecFactory.bzip2Codec(), "data.avro.bzip2", comp);
        try {
            compressAvroFromPsnJson(mapper, PSN_JSON, avroSchema, CodecFactory.xzCodec(AVRO_XZ_PRESET), "data.avro.xz-" + AVRO_XZ_PRESET, comp);
        } catch (Throwable e) {
            System.out.println("Avro XZ failed: " + e.getMessage());
        }

        // Parquet (via Avro schema)
        compressParquetFromPsnJson(mapper, PSN_JSON, avroSchema, pqConf, CompressionCodecName.SNAPPY, "data.parquet.snappy", comp);
        compressParquetFromPsnJson(mapper, PSN_JSON, avroSchema, pqConf, CompressionCodecName.GZIP, "data.parquet.gzip", comp);
        compressParquetFromPsnJson(mapper, PSN_JSON, avroSchema, pqConf, CompressionCodecName.ZSTD, "data.parquet.zstd", comp);
        compressParquetFromPsnJson(mapper, PSN_JSON, avroSchema, pqConf, CompressionCodecName.UNCOMPRESSED, "data.parquet.uncompressed", comp);

        // ORC
        compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.SNAPPY, "data.orc.snappy", comp);
        compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.ZLIB, "data.orc.zlib", comp);
        try {
            compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.ZSTD, "data.orc.zstd", comp);
        } catch (Throwable e) {
            System.out.println("ORC ZSTD failed: " + e.getMessage());
        }
        try {
            compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.LZ4, "data.orc.lz4", comp);
        } catch (Throwable e) {
            System.out.println("ORC LZ4 failed: " + e.getMessage());
        }
        compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.NONE, "data.orc.none", comp);

        System.out.println("+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++");

        // Compute compression metrics vs PSN NDJSON baseline
        for (CompResult r : comp) {
            r.savingsPercent = 100.0 - ((r.sizeMB / psnJsonMB) * 100.0);
            r.compressionRatio = psnJsonMB / r.sizeMB;
        }
        comp.sort(Comparator.comparingDouble((CompResult r) -> -r.savingsPercent));

        // Decompression step (into target/decompress/)
        List<DecompResult> decomp = new ArrayList<>();

        // Raw PSN JSON variants
        decomp.addAll(rawDecompress("data.psn.json.gz"));
        decomp.addAll(rawDecompress("data.psn.json.xz"));
        decomp.addAll(rawDecompress("data.psn.json.bz2"));
        decomp.addAll(rawDecompress("data.psn.json.zst"));
        decomp.addAll(rawDecompress("data.psn.json.snappy"));
        decomp.addAll(rawDecompress("data.psn.json.lz4"));

        // Avro
        decomp.addAll(avroDecompress("data.avro.snappy"));
        decomp.addAll(avroDecompress("data.avro.bzip2"));
        decomp.addAll(avroDecompressPrefix("data.avro.deflate-"));
        decomp.addAll(avroDecompressPrefix("data.avro.xz-"));

        // Parquet
        decomp.addAll(parquetDecompress("data.parquet.snappy"));
        decomp.addAll(parquetDecompress("data.parquet.gzip"));
        decomp.addAll(parquetDecompress("data.parquet.zstd"));
        decomp.addAll(parquetDecompress("data.parquet.uncompressed"));

        // ORC
        decomp.addAll(orcDecompress("data.orc.snappy"));
        decomp.addAll(orcDecompress("data.orc.zlib"));
        decomp.addAll(orcDecompress("data.orc.zstd"));
        decomp.addAll(orcDecompress("data.orc.lz4"));
        decomp.addAll(orcDecompress("data.orc.none"));

        System.out.println("+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++");

        // Compression report
        System.out.println("\nCompression Report (baseline: data.psn.json):");
        System.out.printf("%-30s %-8s %-10s %-8s %-10s%n", "Name", "Size", "Savings", "Ratio", "Time");
        for (CompResult r : comp) {
            System.out.printf("✔ %-27s : %6.2f MB  %6.1f%%   %6.2fx   %6.2f sec%n",
                    r.name, r.sizeMB, r.savingsPercent, r.compressionRatio, r.timeSec);
        }

        System.out.println("+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++");

        if (decomp.isEmpty()) {
            System.out.println("\nNo inputs found to decompress in " + OUT_DIR);
        } else {
            // sort by name for readability
            decomp.sort(Comparator.comparing(r -> r.name));
            System.out.println("\nDecompression Report:");
            System.out.printf("%-35s %-8s %-8s %-10s%n", "Name", "Rows", "Size", "Time");
            for (DecompResult r : decomp) {
                System.out.printf("✔ %-32s %8d  %6.2f MB  %6.2f sec%n",
                        r.name, r.rows, r.outSizeMB, r.timeSec);
            }
            System.out.println("✅ Decompressed JSON written to " + DEC_DIR);
        }
    }

    // PSN NDJSON generation
    static double generatePsnEnvelope(ObjectMapper mapper, String outJson, int numRows) throws IOException {
        long start = System.currentTimeMillis();
        Base64.Encoder b64 = Base64.getEncoder();
        Random rnd = new Random(42L);
        long baseTs = System.currentTimeMillis();

        try (BufferedWriter w = new BufferedWriter(new FileWriter(outJson), IO_BUF)) {
            for (int i = 0; i < numRows; i++) {
                ObjectNode root = mapper.createObjectNode();
                root.put("partition", (int) (i % 16));
                root.put("offset", i);
                root.put("timestamp", baseTs + i);
                root.put("timestamp_type", 0);

                // headers: object with base64 values
                ObjectNode hdr = mapper.createObjectNode();
                for (int h = 0; h < HEADERS_PER_ROW; h++) {
                    byte[] v = new byte[HEADER_VALUE_SIZE];
                    rnd.nextBytes(v);
                    hdr.put("h" + h, b64.encodeToString(v));
                }
                root.set("headers", hdr);

                // key / value as base64
                byte[] key = ("key-" + i).getBytes(StandardCharsets.UTF_8);
                byte[] val = buildValueJson(mapper, i).getBytes(StandardCharsets.UTF_8);
                root.put("key", b64.encodeToString(key));
                root.put("value", b64.encodeToString(val));

                w.write(mapper.writeValueAsString(root));
                w.newLine();
            }
        }
        long end = System.currentTimeMillis();
        return (end - start) / 1000.0;
    }

    static String buildValueJson(ObjectMapper mapper, int i) {
        ObjectNode node = mapper.createObjectNode();
        node.put("id", i);
        node.put("msg", "row_" + i);
        for (int j = 0; j < VALUE_FIELDS; j++) {
            node.put("f" + j, "v_" + i + "_" + j);
        }
        try {
            return mapper.writeValueAsString(node);
        } catch (Exception e) {
            return "{\"id\":" + i + ",\"msg\":\"row_" + i + "\"}";
        }
    }

    // Compression writers
    // Avro schema: partition:int, offset:long, timestamp:long, timestamp_type:int,
    //              headers:map<bytes>, key:bytes, value:bytes
    static Schema avroPsnRawSchema() {
        Schema intT = Schema.create(Schema.Type.INT);
        Schema longT = Schema.create(Schema.Type.LONG);
        Schema bytesT = Schema.create(Schema.Type.BYTES);
        Schema mapBytesT = Schema.createMap(bytesT);

        List<Schema.Field> f = new ArrayList<>();
        f.add(new Schema.Field("partition", intT, null, (Object) null));
        f.add(new Schema.Field("offset", longT, null, (Object) null));
        f.add(new Schema.Field("timestamp", longT, null, (Object) null));
        f.add(new Schema.Field("timestamp_type", intT, null, (Object) null));
        f.add(new Schema.Field("headers", mapBytesT, null, (Object) null));
        f.add(new Schema.Field("key", bytesT, null, (Object) null));
        f.add(new Schema.Field("value", bytesT, null, (Object) null));

        Schema s = Schema.createRecord("PsnRawRecord", null, null, false);
        s.setFields(f);
        return s;
    }

    // ORC: struct<partition:int, offset:bigint, timestamp:bigint, timestamp_type:int,
    //             headers:map<string,binary>, key:binary, value:binary>
    static TypeDescription orcPsnRawSchema() {
        return TypeDescription.createStruct()
                .addField("partition", TypeDescription.createInt())
                .addField("offset", TypeDescription.createLong())
                .addField("timestamp", TypeDescription.createLong())
                .addField("timestamp_type", TypeDescription.createInt())
                .addField("headers", TypeDescription.createMap(TypeDescription.createString(), TypeDescription.createBinary()))
                .addField("key", TypeDescription.createBinary())
                .addField("value", TypeDescription.createBinary());
    }

    static void compressAvroFromPsnJson(ObjectMapper mapper, String psnJson, Schema schema,
                                        CodecFactory codec, String filename, List<CompResult> results) {
        System.out.println("Avro + " + codec + " → " + filename);
        long start = System.currentTimeMillis();
        File out = new File(OUT_DIR + filename);

        try (BufferedReader br = new BufferedReader(new FileReader(psnJson), IO_BUF)) {
            GenericDatumWriter<GenericRecord> dw = new GenericDatumWriter<>(schema);
            DataFileWriter<GenericRecord> fw = new DataFileWriter<>(dw);
            fw.setCodec(codec);
            fw.setSyncInterval(1 << 20);
            fw.create(schema, out);

            String line;
            while ((line = br.readLine()) != null) {
                JsonNode root = mapper.readTree(line);
                GenericRecord rec = new GenericData.Record(schema);

                rec.put("partition", root.get("partition").asInt());
                rec.put("offset", root.get("offset").asLong());
                rec.put("timestamp", root.get("timestamp").asLong());
                rec.put("timestamp_type", root.get("timestamp_type").asInt());
                rec.put("headers", decodeHeadersToAvro(root.get("headers")));
                rec.put("key", ByteBuffer.wrap(Base64.getDecoder().decode(root.get("key").asText())));
                rec.put("value", ByteBuffer.wrap(Base64.getDecoder().decode(root.get("value").asText())));

                fw.append(rec);
            }
            fw.close();
            long end = System.currentTimeMillis();
            results.add(new CompResult(filename, fileMB(out), (end - start) / 1000.0));
        } catch (Exception e) {
            System.out.println("Avro " + filename + " failed: " + e.getMessage());
        }
    }

    static Map<String, ByteBuffer> decodeHeadersToAvro(JsonNode hdrNode) {
        Map<String, ByteBuffer> m = new HashMap<>();
        if (hdrNode != null && hdrNode.isObject()) {
            Iterator<String> it = hdrNode.fieldNames();
            while (it.hasNext()) {
                String k = it.next();
                String v64 = hdrNode.get(k).asText();
                m.put(k, ByteBuffer.wrap(Base64.getDecoder().decode(v64)));
            }
        }
        return m;
    }

    static void compressParquetFromPsnJson(ObjectMapper mapper, String psnJson, Schema avroSchema,
                                           Configuration conf, CompressionCodecName codec,
                                           String filename, List<CompResult> results) {
        try {
            System.out.println("Parquet + " + codec.name() + " → " + filename);
            long start = System.currentTimeMillis();
            Path path = new Path(OUT_DIR + filename);

            ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(path)
                    .withSchema(avroSchema)
                    .withCompressionCodec(codec)
                    .withRowGroupSize(PARQUET_ROW_GROUP_SIZE)
                    .withPageSize(PARQUET_PAGE_SIZE)
                    .withDictionaryEncoding(PARQUET_DICT_ENCODING)
                    .withConf(conf)
                    .build();

            try (BufferedReader br = new BufferedReader(new FileReader(psnJson), IO_BUF)) {
                String line;
                while ((line = br.readLine()) != null) {
                    JsonNode root = mapper.readTree(line);
                    GenericRecord rec = new GenericData.Record(avroSchema);

                    rec.put("partition", root.get("partition").asInt());
                    rec.put("offset", root.get("offset").asLong());
                    rec.put("timestamp", root.get("timestamp").asLong());
                    rec.put("timestamp_type", root.get("timestamp_type").asInt());
                    rec.put("headers", decodeHeadersToAvro(root.get("headers")));
                    rec.put("key", ByteBuffer.wrap(Base64.getDecoder().decode(root.get("key").asText())));
                    rec.put("value", ByteBuffer.wrap(Base64.getDecoder().decode(root.get("value").asText())));

                    writer.write(rec);
                }
            }
            writer.close();
            long end = System.currentTimeMillis();
            results.add(new CompResult(filename, fileMB(new File(OUT_DIR + filename)), (end - start) / 1000.0));
        } catch (Throwable e) {
            System.out.println("Parquet " + codec.name() + " failed: " + e.getMessage());
        }
    }

    static void compressORCFromPsnJson(ObjectMapper mapper, String psnJson, TypeDescription schema,
                                       CompressionKind codec, String filename, List<CompResult> results) {
        try {
            System.out.println("ORC + " + codec.name() + " → " + filename);
            long start = System.currentTimeMillis();

            Configuration conf = new Configuration();
            conf.set("fs.defaultFS", "file:///");
            conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
            conf.setBoolean("fs.file.impl.disable.cache", true);

            Path path = new Path(OUT_DIR + filename);
            Writer writer = OrcFile.createWriter(path, OrcFile.writerOptions(conf).setSchema(schema).compress(codec));

            VectorizedRowBatch batch = schema.createRowBatch();

            LongColumnVector colPartition = (LongColumnVector) batch.cols[0];
            LongColumnVector colOffset = (LongColumnVector) batch.cols[1];
            LongColumnVector colTimestamp = (LongColumnVector) batch.cols[2];
            LongColumnVector colTimestampType = (LongColumnVector) batch.cols[3];
            MapColumnVector colHeaders = (MapColumnVector) batch.cols[4];
            BytesColumnVector colKey = (BytesColumnVector) batch.cols[5];
            BytesColumnVector colValue = (BytesColumnVector) batch.cols[6];

            // Pre-size headers child vectors for this batch
            int childCap = HEADERS_PER_ROW * batch.getMaxSize();
            ((BytesColumnVector) colHeaders.keys).ensureSize(childCap, false);
            ((BytesColumnVector) colHeaders.values).ensureSize(childCap, false);
            colHeaders.childCount = 0;

            try (BufferedReader br = new BufferedReader(new FileReader(psnJson), IO_BUF)) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (batch.size == batch.getMaxSize()) {
                        writer.addRowBatch(batch);
                        batch.reset();
                        // re-presize for next batch
                        ((BytesColumnVector) colHeaders.keys).ensureSize(childCap, false);
                        ((BytesColumnVector) colHeaders.values).ensureSize(childCap, false);
                        colHeaders.childCount = 0;
                    }
                    int r = batch.size++;

                    JsonNode root = mapper.readTree(line);

                    colPartition.vector[r] = root.get("partition").asInt();
                    colOffset.vector[r] = root.get("offset").asLong();
                    colTimestamp.vector[r] = root.get("timestamp").asLong();
                    colTimestampType.vector[r] = root.get("timestamp_type").asInt();

                    // headers from JSON (base64 -> binary)
                    fillOrcHeadersFromJson(colHeaders, r, root.get("headers"));

                    // key/value
                    byte[] key = Base64.getDecoder().decode(root.get("key").asText());
                    byte[] val = Base64.getDecoder().decode(root.get("value").asText());
                    colKey.setVal(r, key);
                    colValue.setVal(r, val);
                }
                if (batch.size > 0) writer.addRowBatch(batch);
            }

            writer.close();
            long end = System.currentTimeMillis();
            results.add(new CompResult(filename, fileMB(new File(OUT_DIR + filename)), (end - start) / 1000.0));
        } catch (Throwable e) {
            System.out.println("ORC " + codec.name() + " failed: " + e.getMessage());
        }
    }

    // ORC header helpers
    static void fillOrcHeadersFromJson(MapColumnVector mapCol, int rowIndex, JsonNode hdrNode) {
        if (hdrNode == null || !hdrNode.isObject()) {
            mapCol.offsets[rowIndex] = mapCol.childCount;
            mapCol.lengths[rowIndex] = 0;
            return;
        }
        int count = hdrNode.size();
        long base = mapCol.childCount;
        int needed = (int) (base + count);

        BytesColumnVector keyCol = (BytesColumnVector) mapCol.keys;
        BytesColumnVector valCol = (BytesColumnVector) mapCol.values;

        // Preserve previously written child data if we need to grow
        keyCol.ensureSize(needed, true);
        valCol.ensureSize(needed, true);

        mapCol.offsets[rowIndex] = base;
        mapCol.lengths[rowIndex] = count;

        int i = 0;
        Iterator<String> it = hdrNode.fieldNames();
        while (it.hasNext()) {
            String k = it.next();
            byte[] v = Base64.getDecoder().decode(hdrNode.get(k).asText());

            int idx = (int) (base + i);
            keyCol.setVal(idx, k.getBytes(StandardCharsets.UTF_8));
            valCol.setVal(idx, v);
            i++;
        }
        mapCol.childCount = needed;
    }

    // Raw compressors
    interface OSupplier {
        OutputStream get() throws IOException;
    }

    static OutputStream buffOut(String path) throws IOException {
        return new BufferedOutputStream(new FileOutputStream(path), IO_BUF);
    }

    static void compressRaw(String inFile, String outName, OSupplier supplier, String label, List<CompResult> results) {
        System.out.println("Raw PSN NDJSON + " + label + " → " + outName);
        long start = System.currentTimeMillis();
        File out = new File(OUT_DIR + outName);
        try (BufferedInputStream in = new BufferedInputStream(new FileInputStream(inFile), IO_BUF);
             OutputStream os = supplier.get()) {
            in.transferTo(os);
        } catch (Exception e) {
            System.out.println("Raw " + outName + " failed: " + e.getMessage());
            return;
        }
        long end = System.currentTimeMillis();
        results.add(new CompResult(outName, fileMB(out), (end - start) / 1000.0));
    }

    // Decompression (to PSN NDJSON)
    static List<DecompResult> rawDecompress(String name) throws IOException {
        File in = new File(OUT_DIR + name);
        if (!in.exists()) return Collections.emptyList();
        String outName = name + ".json";
        System.out.println("🔽 RAW → " + name + "  →  " + outName);

        long start = System.currentTimeMillis();
        long rows = 0;

        try (InputStream fis = new BufferedInputStream(new FileInputStream(in), IO_BUF);
             InputStream is = openRawStream(name, fis);
             BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8), IO_BUF);
             BufferedWriter out = new BufferedWriter(new FileWriter(DEC_DIR + outName), IO_BUF)) {
            String line;
            while ((line = br.readLine()) != null) {
                out.write(line);
                out.newLine();
                rows++;
            }
        }
        long end = System.currentTimeMillis();
        double sizeMB = fileMB(DEC_DIR + outName);
        return Collections.singletonList(new DecompResult(name, rows, sizeMB, (end - start) / 1000.0));
    }

    static InputStream openRawStream(String name, InputStream fis) throws IOException {
        if (name.endsWith(".gz")) return new GZIPInputStream(fis, IO_BUF);
        if (name.endsWith(".xz")) return new XZInputStream(fis);
        if (name.endsWith(".bz2")) return new BZip2CompressorInputStream(fis, true);
        if (name.endsWith(".zst")) return new ZstdInputStream(fis);
        if (name.endsWith(".snappy")) return new SnappyInputStream(fis);
        if (name.endsWith(".lz4")) return new FramedLZ4CompressorInputStream(fis);
        throw new IllegalArgumentException("Unknown raw file: " + name);
    }

    static List<DecompResult> avroDecompress(String name) throws IOException {
        File in = new File(OUT_DIR + name);
        if (!in.exists()) return Collections.emptyList();
        String outName = name + ".json";
        System.out.println("🔽 AVRO → " + name + "  →  " + outName);

        long start = System.currentTimeMillis();
        long rows = 0;
        ObjectMapper mapper = new ObjectMapper();
        Base64.Encoder b64 = Base64.getEncoder();

        // Force GenericRecord to use String for strings if your Avro version supports it
        try (DataFileReader<GenericRecord> reader =
                     new DataFileReader<>(in, new GenericDatumReader<>());
             BufferedWriter w = new BufferedWriter(new FileWriter(DEC_DIR + outName), IO_BUF)) {

            GenericRecord rec = null;
            while (reader.hasNext()) {
                rec = reader.next(rec);
                ObjectNode root = mapper.createObjectNode();

                root.put("partition", (Integer) rec.get("partition"));
                root.put("offset", (Long) rec.get("offset"));
                root.put("timestamp", (Long) rec.get("timestamp"));
                root.put("timestamp_type", (Integer) rec.get("timestamp_type"));

                // headers: Map<CharSequence, ByteBuffer>
                ObjectNode hdr = mapper.createObjectNode();
                @SuppressWarnings("unchecked")
                Map<CharSequence, ByteBuffer> map = (Map<CharSequence, ByteBuffer>) rec.get("headers");
                if (map != null) {
                    for (Map.Entry<CharSequence, ByteBuffer> e : map.entrySet()) {
                        String key = e.getKey().toString();     // Utf8 -> String
                        ByteBuffer dup = e.getValue().duplicate();
                        byte[] b = new byte[dup.remaining()];
                        dup.get(b);
                        hdr.put(key, b64.encodeToString(b));
                    }
                }
                root.set("headers", hdr);

                // key/value
                ByteBuffer k = ((ByteBuffer) rec.get("key")).duplicate();
                ByteBuffer v = ((ByteBuffer) rec.get("value")).duplicate();
                byte[] kb = new byte[k.remaining()], vb = new byte[v.remaining()];
                k.get(kb);
                v.get(vb);
                root.put("key", b64.encodeToString(kb));
                root.put("value", b64.encodeToString(vb));

                w.write(mapper.writeValueAsString(root));
                w.newLine();
                rows++;
            }
        }
        long end = System.currentTimeMillis();
        return Collections.singletonList(new DecompResult(name, rows, fileMB(DEC_DIR + outName), (end - start) / 1000.0));
    }


    static List<DecompResult> avroDecompressPrefix(String prefix) throws IOException {
        File dir = new File(OUT_DIR);
        File[] matches = dir.listFiles((d, n) -> n.startsWith(prefix));
        if (matches == null) return Collections.emptyList();
        List<DecompResult> rs = new ArrayList<>();
        for (File f : matches) rs.addAll(avroDecompress(f.getName()));
        return rs;
    }

    static List<DecompResult> parquetDecompress(String name) throws IOException {
        File in = new File(OUT_DIR + name);
        if (!in.exists()) return Collections.emptyList();
        String outName = name + ".json";
        System.out.println("🔽 PARQUET → " + name + "  →  " + outName);

        long start = System.currentTimeMillis();
        long rows = 0;
        ObjectMapper mapper = new ObjectMapper();
        Base64.Encoder b64 = Base64.getEncoder();

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        conf.setBoolean("fs.file.impl.disable.cache", true);

        Path path = new Path(in.getAbsolutePath());
        try (ParquetReader<GenericRecord> reader =
                     AvroParquetReader.<GenericRecord>builder(path).withConf(conf).build();
             BufferedWriter w = new BufferedWriter(new FileWriter(DEC_DIR + outName), IO_BUF)) {

            GenericRecord rec;
            while ((rec = reader.read()) != null) {
                ObjectNode root = mapper.createObjectNode();

                // Numbers: avoid ClassCastException by going through Number
                root.put("partition", ((Number) rec.get("partition")).intValue());
                root.put("offset", ((Number) rec.get("offset")).longValue());
                root.put("timestamp", ((Number) rec.get("timestamp")).longValue());
                root.put("timestamp_type", ((Number) rec.get("timestamp_type")).intValue());

                // headers: keys are Utf8 (CharSequence).
                // NOT To cast to String.
                ObjectNode hdr = mapper.createObjectNode();
                Object headersObj = rec.get("headers");
                if (headersObj instanceof Map) {
                    Map<?, ?> map = (Map<?, ?>) headersObj;
                    for (Map.Entry<?, ?> e : map.entrySet()) {
                        String key = String.valueOf(e.getKey());   // Utf8 -> String safely
                        ByteBuffer bb = (ByteBuffer) e.getValue(); // values are ByteBuffer
                        ByteBuffer dup = bb.duplicate();
                        byte[] b = new byte[dup.remaining()];
                        dup.get(b);
                        hdr.put(key, b64.encodeToString(b));
                    }
                }
                root.set("headers", hdr);

                // key/value are ByteBuffer
                ByteBuffer k = ((ByteBuffer) rec.get("key")).duplicate();
                ByteBuffer v = ((ByteBuffer) rec.get("value")).duplicate();
                byte[] kb = new byte[k.remaining()], vb = new byte[v.remaining()];
                k.get(kb);
                v.get(vb);
                root.put("key", b64.encodeToString(kb));
                root.put("value", b64.encodeToString(vb));

                w.write(mapper.writeValueAsString(root));
                w.newLine();
                rows++;
            }
        }

        long end = System.currentTimeMillis();
        return Collections.singletonList(new DecompResult(name, rows, fileMB(DEC_DIR + outName), (end - start) / 1000.0));
    }


    static List<DecompResult> orcDecompress(String name) throws IOException {
        File in = new File(OUT_DIR + name);
        if (!in.exists()) return Collections.emptyList();
        String outName = name + ".json";
        System.out.println("🔽 ORC → " + name + "  →  " + outName);

        long start = System.currentTimeMillis();
        long rows = 0;
        ObjectMapper mapper = new ObjectMapper();
        Base64.Encoder b64 = Base64.getEncoder();

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        conf.setBoolean("fs.file.impl.disable.cache", true);

        try (BufferedWriter w = new BufferedWriter(new FileWriter(DEC_DIR + outName), IO_BUF)) {
            Reader r = OrcFile.createReader(new Path(in.getAbsolutePath()), OrcFile.readerOptions(conf));
            try (RecordReader rr = r.rows()) {
                VectorizedRowBatch batch = r.getSchema().createRowBatch();
                while (rr.nextBatch(batch)) {
                    LongColumnVector cPart = (LongColumnVector) batch.cols[0];
                    LongColumnVector cOff = (LongColumnVector) batch.cols[1];
                    LongColumnVector cTs = (LongColumnVector) batch.cols[2];
                    LongColumnVector cTst = (LongColumnVector) batch.cols[3];
                    MapColumnVector cHdrs = (MapColumnVector) batch.cols[4];
                    BytesColumnVector cKey = (BytesColumnVector) batch.cols[5];
                    BytesColumnVector cVal = (BytesColumnVector) batch.cols[6];

                    for (int i = 0; i < batch.size; i++) {
                        ObjectNode root = mapper.createObjectNode();
                        root.put("partition", (int) cPart.vector[i]);
                        root.put("offset", cOff.vector[i]);
                        root.put("timestamp", cTs.vector[i]);
                        root.put("timestamp_type", (int) cTst.vector[i]);

                        // headers map
                        ObjectNode hdr = mapper.createObjectNode();
                        long off = cHdrs.offsets[i];
                        long len = cHdrs.lengths[i];
                        BytesColumnVector kCol = (BytesColumnVector) cHdrs.keys;
                        BytesColumnVector vCol = (BytesColumnVector) cHdrs.values;
                        for (int j = 0; j < len; j++) {
                            int idx = (int) (off + j);
                            String k = new String(kCol.vector[idx], kCol.start[idx], kCol.length[idx], StandardCharsets.UTF_8);
                            byte[] vb = Arrays.copyOfRange(vCol.vector[idx], vCol.start[idx], vCol.start[idx] + vCol.length[idx]);
                            hdr.put(k, b64.encodeToString(vb));
                        }
                        root.set("headers", hdr);

                        // key/value
                        byte[] kb = Arrays.copyOfRange(cKey.vector[i], cKey.start[i], cKey.start[i] + cKey.length[i]);
                        byte[] vb = Arrays.copyOfRange(cVal.vector[i], cVal.start[i], cVal.start[i] + cVal.length[i]);
                        root.put("key", b64.encodeToString(kb));
                        root.put("value", b64.encodeToString(vb));

                        w.write(mapper.writeValueAsString(root));
                        w.newLine();
                        rows++;
                    }
                }
            }
        } catch (Throwable t) {
            System.err.println("ORC read failed: " + t.getMessage());
            throw t;
        }

        long end = System.currentTimeMillis();
        return Collections.singletonList(new DecompResult(name, rows, fileMB(DEC_DIR + outName), (end - start) / 1000.0));
    }

    // Utils
    static double fileMB(File f) {
        return f.length() / (1024.0 * 1024.0);
    }

    static double fileMB(String path) {
        return fileMB(new File(path));
    }

    // clean directory
    static void cleanDir(String dirPath) {
        File dir = new File(dirPath);
        if (dir.exists()) {
            File[] files = dir.listFiles();
            if (files != null) for (File f : files)
                if (!f.delete()) {
                    System.err.println("⚠️  Couldn’t delete " + f.getAbsolutePath());
                }
            System.out.println("🧹 Cleared " + dirPath);
        } else {
            dir.mkdirs();
            System.out.println("📁 Created " + dirPath);
        }
    }
}
