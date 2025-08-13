
# CompressionAlgorithmBenchmark

Compression & Decompression Algorithms with Different File Format Benchmarking

***To evaluate the efficiency of various serialisation formats and compression techniques in terms of:***

_1.File size reduction (compression savings)_

_2.Compression ratio_

_3.Time taken to compress_

>***This helps us select the most space-efficient and performant format for large-scale data storage in systems like AWS S3, HDFS, or for downstream analytics using engines like Apache Hive, Athena, or BigQuery***

## <ins>Approach Overview</ins>
Here benchmarked multiple formats:

_1.Raw JSON (baseline)_

_2.Avro_

_3.Parquet_

_4.ORC_

## <ins>Each format is tested with several compression codecs:</ins>

_1.Avro: Snappy, Deflate, BZip2, XZ_

_2.Parquet: Snappy, GZIP, ZSTD, LZ4_RAW, Uncompressed_

_3.ORC: Snappy, ZLIB, ZSTD, LZO, LZ4, None_

_4.Raw JSON: GZIP, BZIP2, XZ_


## <ins>BenchMark Result</ins>

```
File Size Report: (10,00,000 JSON records and the tmp schema)

Name format - > data.<format>.<compression_technique>       

Compression Report (baseline: data.tmp.json):

Name                            Size          Savings    Ratio    Time      
✔ data.tmp.json.xz            :  534.42 MB    84.3%     6.36x   2764.69 sec
✔ data.parquet.zstd           :  542.02 MB    84.0%     6.27x    458.38 sec
✔ data.avro.xz-9              :  548.65 MB    83.8%     6.19x    749.33 sec
✔ data.orc.zstd               :  556.94 MB    83.6%     6.10x     16.19 sec
✔ data.avro.bzip2             :  613.12 MB    81.9%     5.54x    193.12 sec
✔ data.tmp.json.zst           :  643.61 MB    81.1%     5.28x      8.94 sec
✔ data.tmp.json.bz2           :  671.02 MB    80.2%     5.06x    276.97 sec
✔ data.parquet.gzip           :  775.31 MB    77.2%     4.38x     52.79 sec
✔ data.avro.deflate-9         :  837.32 MB    75.3%     4.06x     56.82 sec
✔ data.tmp.json.gz            :  849.13 MB    75.0%     4.00x     43.76 sec
✔ data.orc.zlib               :  898.69 MB    73.5%     3.78x     28.59 sec
✔ data.orc.lz4                :  985.88 MB    71.0%     3.45x     14.53 sec
✔ data.orc.snappy             : 1010.36 MB    70.3%     3.36x     14.01 sec
✔ data.parquet.snappy         : 1050.49 MB    69.1%     3.23x     14.81 sec
✔ data.avro.snappy            : 1086.01 MB    68.0%     3.13x     25.99 sec
✔ data.tmp.json.snappy        : 1401.37 MB    58.7%     2.42x      7.00 sec
✔ data.orc.none               : 2411.44 MB    29.0%     1.41x     11.17 sec
✔ data.parquet.uncompressed   : 2464.96 MB    27.4%     1.38x     17.80 sec
✔ data.tmp.json               : 3396.75 MB     0.0%     1.00x     17.24 sec


+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++

Decompression Report:

Name                                Rows     Size          Time      
✔ data.avro.bzip2                   1000000  3396.75 MB   78.88 sec
✔ data.avro.deflate-9               1000000  3396.75 MB   20.69 sec
✔ data.avro.snappy                  1000000  3396.75 MB   12.42 sec
✔ data.avro.xz-9                    1000000  3396.75 MB   63.86 sec
✔ data.orc.lz4                      1000000  3396.75 MB   21.24 sec
✔ data.orc.none                     1000000  3396.75 MB   24.24 sec
✔ data.orc.snappy                   1000000  3396.75 MB   21.32 sec
✔ data.orc.zlib                     1000000  3396.75 MB   15.79 sec
✔ data.orc.zstd                     1000000  3396.75 MB   18.15 sec
✔ data.parquet.gzip                 1000000  3396.75 MB   22.94 sec
✔ data.parquet.snappy               1000000  3396.75 MB   19.09 sec
✔ data.parquet.uncompressed         1000000  3396.75 MB   18.39 sec
✔ data.parquet.zstd                 1000000  3396.75 MB   14.37 sec
✔ data.tmp.json.bz2                 1000000  3396.75 MB   77.62 sec
✔ data.tmp.json.gz                  1000000  3396.75 MB   13.25 sec
✔ data.tmp.json.snappy              1000000  3396.75 MB   10.93 sec
✔ data.tmp.json.xz                  1000000  3396.75 MB   60.83 sec
✔ data.tmp.json.zst                 1000000  3396.75 MB   11.57 sec

```


## License
[![MIT License](https://img.shields.io/badge/License-MIT-green.svg)](https://choosealicense.com/licenses/mit/)
[![GPLv3 License](https://img.shields.io/badge/License-GPL%20v3-yellow.svg)](https://opensource.org/licenses/)
[![AGPL License](https://img.shields.io/badge/license-AGPL-blue.svg)](http://www.gnu.org/licenses/agpl-3.0)


