package org.example;

import com.fasterxml.jackson.databind.JsonNode;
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
import org.apache.hadoop.hive.ql.exec.vector.*;
import org.apache.orc.*;
import org.apache.orc.Writer;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.Base64;
import java.util.zip.Deflater;
import org.apache.commons.compress.compressors.gzip.GzipCompressorOutputStream;
import org.apache.commons.compress.compressors.gzip.GzipParameters;
import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream;
import org.tukaani.xz.XZOutputStream;
import org.tukaani.xz.LZMA2Options;

public class FormatBenchmarkSchemaCompressor {

    // ---------------- Tunables ----------------
    static final int NUM_ROWS = 1000;              // <<< the only parameter you need now
    static final String OUT_DIR = "target/compressed/";
    static final String PSN_JSON = OUT_DIR + "data.psn.json";

    // Header payload knobs (to add realistic size to headers)
    static final int HEADERS_PER_ROW = 8;
    static final int HEADER_VALUE_SIZE = 64; // bytes per header value

    // "Value" payload generator (smallish JSON body so value isn't empty). No external column parameter.
    static final int VALUE_FIELDS = 100;      // fixed width synthetic value JSON

    // Compression levels (max for now; you can relax later)
    static final int GZIP_LEVEL = Deflater.BEST_COMPRESSION; // 9
    static final int BZIP2_BLOCK_SIZE = 9;                   // 1..9
    static final int XZ_PRESET = 9;                          // 0..9

    static final int AVRO_DEFLATE_LEVEL = 9;                 // 0..9
    static final int AVRO_XZ_PRESET = 9;                     // 0..9

    // Parquet tuning
    static final long PARQUET_ROW_GROUP_SIZE = 128L * 1024 * 1024;
    static final int PARQUET_PAGE_SIZE = 1 * 1024 * 1024;
    static final boolean PARQUET_DICT_ENCODING = true;
    static final int PARQUET_ZSTD_LEVEL = 19; // hint; honored by many parquet builds

    // ----------------------------------------------------------------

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

        // 1) Generate PSN RAW NDJSON baseline (data.psn.json)
        System.out.println("🚀 Generating data.psn.json (NDJSON PSN RAW envelope)...");
        double psnJsonTime = generatePsnEnvelope(mapper, PSN_JSON, NUM_ROWS);
        double psnJsonMB = fileMB(PSN_JSON);
        System.out.printf("✔ data.psn.json (%.2f MB) built in %.2f sec%n", psnJsonMB, psnJsonTime);

        List<Result> results = new ArrayList<>();
        results.add(new Result("data.psn.json", psnJsonMB, psnJsonTime));

        // 2) Compress PSN NDJSON (raw JSON compressors)
        compressRaw(PSN_JSON, "data.psn.json.gz",  () -> {
            GzipParameters p = new GzipParameters();
            p.setCompressionLevel(GZIP_LEVEL);
            return new GzipCompressorOutputStream(
                    new BufferedOutputStream(new FileOutputStream(OUT_DIR + "data.psn.json.gz"), 1 << 20), p);
        }, "GZIP-" + GZIP_LEVEL, results);

        compressRaw(PSN_JSON, "data.psn.json.xz",  () ->
                new XZOutputStream(new BufferedOutputStream(new FileOutputStream(OUT_DIR + "data.psn.json.xz"), 1 << 20),
                        new LZMA2Options(XZ_PRESET)), "XZ-" + XZ_PRESET, results);

        compressRaw(PSN_JSON, "data.psn.json.bz2", () ->
                new BZip2CompressorOutputStream(
                        new BufferedOutputStream(new FileOutputStream(OUT_DIR + "data.psn.json.bz2"), 1 << 20),
                        BZIP2_BLOCK_SIZE), "BZIP2-" + BZIP2_BLOCK_SIZE, results);

        // 3) Build Avro / Parquet / ORC by reading PSN JSON and decoding base64
        Schema avroSchema = avroPsnRawSchema();
        TypeDescription orcSchema = orcPsnRawSchema();

        // Parquet FS conf
        Configuration pqConf = new Configuration();
        pqConf.set("fs.defaultFS", "file:///");
        pqConf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        pqConf.setBoolean("fs.file.impl.disable.cache", true);
        pqConf.setInt("parquet.compression.codec.zstd.level", PARQUET_ZSTD_LEVEL);

        // Avro
        compressAvroFromPsnJson(mapper, PSN_JSON, avroSchema, CodecFactory.snappyCodec(),                   "data.avro.snappy", results);
        compressAvroFromPsnJson(mapper, PSN_JSON, avroSchema, CodecFactory.deflateCodec(AVRO_DEFLATE_LEVEL),"data.avro.deflate-" + AVRO_DEFLATE_LEVEL, results);
        compressAvroFromPsnJson(mapper, PSN_JSON, avroSchema, CodecFactory.bzip2Codec(),                    "data.avro.bzip2", results);
        try {
            compressAvroFromPsnJson(mapper, PSN_JSON, avroSchema, CodecFactory.xzCodec(AVRO_XZ_PRESET),     "data.avro.xz-" + AVRO_XZ_PRESET, results);
        } catch (Throwable e) {
            System.out.println("❌ Avro XZ failed: " + e.getMessage());
        }

        // Parquet (via Avro schema)
        compressParquetFromPsnJson(mapper, PSN_JSON, avroSchema, pqConf, CompressionCodecName.SNAPPY,       "data.parquet.snappy", results);
        compressParquetFromPsnJson(mapper, PSN_JSON, avroSchema, pqConf, CompressionCodecName.GZIP,         "data.parquet.gzip", results);
        compressParquetFromPsnJson(mapper, PSN_JSON, avroSchema, pqConf, CompressionCodecName.ZSTD,         "data.parquet.zstd", results);
        compressParquetFromPsnJson(mapper, PSN_JSON, avroSchema, pqConf, CompressionCodecName.UNCOMPRESSED, "data.parquet.uncompressed", results);

        // ORC (with header map fixes)
        compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.SNAPPY, "data.orc.snappy", results);
        compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.ZLIB,   "data.orc.zlib", results);
        try { compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.ZSTD, "data.orc.zstd", results); }
        catch (Throwable e) { System.out.println("❌ ORC ZSTD failed: " + e.getMessage()); }
        try { compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.LZ4,  "data.orc.lz4", results); }
        catch (Throwable e) { System.out.println("❌ ORC LZ4 failed: " + e.getMessage()); }
        compressORCFromPsnJson(mapper, PSN_JSON, orcSchema, CompressionKind.NONE,   "data.orc.none", results);

        // 4) Compute metrics vs PSN JSON baseline
        for (Result r : results) {
            r.savingsPercent = 100.0 - ((r.sizeMB / psnJsonMB) * 100.0);
            r.compressionRatio = psnJsonMB / r.sizeMB;
        }
        results.sort(Comparator.comparingDouble((Result r) -> -r.savingsPercent));

        // 5) Report
        System.out.println("\n📊 File Size Report (baseline: data.psn.json):");
        System.out.printf("%-30s %-8s %-10s %-8s %-10s%n", "Name", "Size", "Savings", "Ratio", "Time");
        for (Result r : results) {
            System.out.printf("✔ %-27s : %6.2f MB  %6.1f%%   %6.2fx   %6.2f sec%n",
                    r.name, r.sizeMB, r.savingsPercent, r.compressionRatio, r.timeSec);
        }
    }

    // ---------------- Generate PSN NDJSON directly ----------------

    static double generatePsnEnvelope(ObjectMapper mapper, String outJson, int numRows) throws IOException {
        long start = System.currentTimeMillis();
        Base64.Encoder b64 = Base64.getEncoder();
        Random rnd = new Random(42L);
        long baseTs = System.currentTimeMillis();

        try (BufferedWriter w = new BufferedWriter(new FileWriter(outJson), 1 << 20)) {
            for (int i = 0; i < numRows; i++) {
                ObjectNode root = mapper.createObjectNode();
                root.put("partition", (int)(i % 16));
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
        // Synthetic JSON body with fixed number of fields (no external column parameter)
        ObjectNode node = mapper.createObjectNode();
        node.put("id", i);
        node.put("msg", "row_" + i);
        for (int j = 0; j < VALUE_FIELDS; j++) {
            node.put("f" + j, "v_" + i + "_" + j);
        }
        try {
            return mapper.writeValueAsString(node);
        } catch (Exception e) {
            // Fallback minimal payload
            return "{\"id\":" + i + ",\"msg\":\"row_" + i + "\"}";
        }
    }

    // ---------------- Writers that read PSN JSON and decode base64 ----------------

    static void compressAvroFromPsnJson(ObjectMapper mapper, String psnJson, Schema schema,
                                        CodecFactory codec, String filename, List<Result> results) {
        System.out.println("📦 Avro + " + codec + " → " + filename);
        long start = System.currentTimeMillis();
        File out = new File(OUT_DIR + filename);

        try (BufferedReader br = new BufferedReader(new FileReader(psnJson), 1 << 20)) {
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

                Map<String, ByteBuffer> hdr = decodeHeadersToAvro(root.get("headers"));
                rec.put("headers", hdr);

                byte[] key = Base64.getDecoder().decode(root.get("key").asText());
                byte[] val = Base64.getDecoder().decode(root.get("value").asText());
                rec.put("key", ByteBuffer.wrap(key));
                rec.put("value", ByteBuffer.wrap(val));

                fw.append(rec);
            }
            fw.close();
            long end = System.currentTimeMillis();
            results.add(new Result(filename, fileMB(out), (end - start) / 1000.0));
        } catch (Exception e) {
            System.out.println("❌ Avro " + filename + " failed: " + e.getMessage());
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
                                           String filename, List<Result> results) {
        try {
            System.out.println("📦 Parquet + " + codec.name() + " → " + filename);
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

            try (BufferedReader br = new BufferedReader(new FileReader(psnJson), 1 << 20)) {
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
            results.add(new Result(filename, fileMB(new File(OUT_DIR + filename)), (end - start) / 1000.0));
        } catch (Throwable e) {
            System.out.println("❌ Parquet " + codec.name() + " failed: " + e.getMessage());
        }
    }

    static void compressORCFromPsnJson(ObjectMapper mapper, String psnJson, TypeDescription schema,
                                       CompressionKind codec, String filename, List<Result> results) {
        try {
            System.out.println("📦 ORC + " + codec.name() + " → " + filename);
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

            try (BufferedReader br = new BufferedReader(new FileReader(psnJson), 1 << 20)) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (batch.size == batch.getMaxSize()) {
                        writer.addRowBatch(batch);
                        batch.reset();
                        // re-presize for the fresh batch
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

                    // headers from JSON (base64)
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
            results.add(new Result(filename, fileMB(new File(OUT_DIR + filename)), (end - start) / 1000.0));
        } catch (Throwable e) {
            System.out.println("❌ ORC " + codec.name() + " failed: " + e.getMessage());
        }
    }

    // ---------------- ORC header helpers ----------------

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
            String v64 = hdrNode.get(k).asText();
            byte[] v = Base64.getDecoder().decode(v64);

            int idx = (int) (base + i);
            keyCol.setVal(idx, k.getBytes(StandardCharsets.UTF_8));
            valCol.setVal(idx, v);
            i++;
        }
        mapCol.childCount = needed;
    }

    // ---------------- Raw JSON compressors ----------------

    interface OSupplier { OutputStream get() throws IOException; }

    static void compressRaw(String inFile, String outName, OSupplier supplier, String label, List<Result> results) {
        System.out.println("📦 Raw PSN NDJSON + " + label + " → " + outName);
        long start = System.currentTimeMillis();
        File out = new File(OUT_DIR + outName);
        try (BufferedInputStream in = new BufferedInputStream(new FileInputStream(inFile), 1 << 20);
             OutputStream os = supplier.get()) {
            in.transferTo(os);
        } catch (Exception e) {
            System.out.println("❌ Raw " + outName + " failed: " + e.getMessage());
            return;
        }
        long end = System.currentTimeMillis();
        results.add(new Result(outName, fileMB(out), (end - start) / 1000.0));
    }

    // ---------------- Schemas ----------------

    // Avro: partition:int, offset:long, timestamp:long, timestamp_type:int,
    //       headers:map<bytes>, key:bytes, value:bytes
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

    // ---------------- Utils ----------------

    static double fileMB(File f) { return f.length() / (1024.0 * 1024.0); }
    static double fileMB(String path) { return fileMB(new File(path)); }

    static void cleanOutputDir() {
        File dir = new File(OUT_DIR);
        if (dir.exists()) {
            for (File f : Objects.requireNonNull(dir.listFiles())) {
                if (!f.delete()) {
                    System.err.println("❌ Failed to delete " + f.getAbsolutePath());
                }
            }
            System.out.println("🧹 Cleared " + OUT_DIR);
        } else {
            dir.mkdirs();
            System.out.println("📁 Created " + OUT_DIR);
        }
    }
}
