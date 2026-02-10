# PackStream Serialization Benchmark Results

Comparing 5 serialization backends for the PackStream wire format used by the Neo4j BOLT protocol.

## Setup

- **Machine**: Dedicated benchmark PC
- **GHC**: 9.10.3, `-O2`
- **Criterion**: `--time-limit 10`, `+RTS -N1 -RTS` (single-threaded)
- **Seed**: 42 (deterministic QuickCheck-generated test cases)
- **Test cases**: 24 total (4 hand-crafted + 20 generated at varying sizes)
- **Backends**: binary (current default), cereal, persist, bytebuild+bytesmith, flatparse+BSB
- **Date**: 2026-02-10

## Overall Rankings (geometric mean across 24 cases)

### Encoding

| Rank | Backend              | Geo Mean  | vs binary |
|------|----------------------|-----------|-----------|
| 1    | **persist**          | 156 ns    | 1.83x     |
| 2    | bytebuild+bytesmith  | 167 ns    | 1.71x     |
| 3    | flatparse+BSB        | 224 ns    | 1.27x     |
| 4    | cereal               | 232 ns    | 1.23x     |
| 5    | binary               | 285 ns    | baseline  |

### Decoding

| Rank | Backend              | Geo Mean  | vs binary |
|------|----------------------|-----------|-----------|
| 1    | **flatparse+BSB**    | 90 ns     | 2.10x     |
| 2    | bytebuild+bytesmith  | 105 ns    | 1.80x     |
| 3    | persist              | 108 ns    | 1.75x     |
| 4    | cereal               | 130 ns    | 1.45x     |
| 5    | binary               | 189 ns    | baseline  |

## Detailed Results

### Encoding (ns)

| Case         | binary | cereal | persist    | bytebuild+bytesmith | flatparse+BSB |
|--------------|-------:|-------:|-----------:|---------------------:|--------------:|
| smallInt     |     72 |     70 |         62 |              **30**  |            72 |
| smallString  |    105 |     88 |         85 |              **56**  |           112 |
| mediumDict   |   1684 |   1286 |    **771** |                1662  |          1343 |
| bigNode      |   2110 |   1619 |    **870** |                1863  |          1405 |
| tiny_1       |     86 |     80 |         63 |              **29**  |            81 |
| tiny_2       |    117 |     85 |         80 |              **54**  |           103 |
| tiny_3       |    592 |    496 |    **285** |                 522  |           465 |
| tiny_4       |    106 |     71 |         65 |              **33**  |            71 |
| tiny_5       |    393 |    306 |    **151** |                 258  |           234 |
| small_1      |     88 |     71 |         67 |              **30**  |            73 |
| small_2      |    330 |    291 |    **177** |                 328  |           297 |
| small_3      |    729 |    569 |    **295** |                 661  |           501 |
| small_4      |     92 |     71 |         66 |              **34**  |            73 |
| small_5      |   1012 |    881 |    **365** |                 773  |           620 |
| medium_1     |     76 |     71 |         65 |              **31**  |            72 |
| medium_2     |    324 |    296 |    **176** |                 282  |           296 |
| medium_3     |    724 |    576 |    **301** |                 648  |           505 |
| medium_4     |    104 |     71 |         64 |              **32**  |            73 |
| medium_5     |   1011 |    857 |    **370** |                 789  |           622 |
| large_1      |     76 |     70 |         64 |              **31**  |            84 |
| large_2      |    322 |    294 |    **170** |                 289  |           290 |
| large_3      |    749 |    569 |    **306** |                 638  |           513 |
| large_4      |    102 |     71 |         66 |              **32**  |            87 |
| large_5      |   1855 |   1383 |    **589** |                1401  |          1032 |

### Decoding (ns)

| Case         | binary | cereal | persist | bytebuild+bytesmith | flatparse+BSB   |
|--------------|-------:|-------:|--------:|---------------------:|-----------------:|
| smallInt     |     66 |     24 |      30 |              **16**  |               19 |
| smallString  |     92 |     58 |      61 |                  50  |          **42**  |
| mediumDict   |   1100 |   1368 |     904 |                1327  |         **828**  |
| bigNode      |    812 |    997 |     826 |                1022  |         **713**  |
| tiny_1       |     65 |     23 |      29 |              **16**  |               17 |
| tiny_2       |     99 |     65 |      70 |                  57  |          **48**  |
| tiny_3       |    400 |    421 | **265** |                 425  |             269  |
| tiny_4       |     78 |     26 |      31 |              **18**  |               28 |
| tiny_5       |    174 |    165 |     105 |                 110  |          **88**  |
| small_1      |     68 |     24 |      30 |              **16**  |               20 |
| small_2      |    226 |    222 |     137 |                 228  |         **132**  |
| small_3      |    431 |    495 |     286 |                 451  |         **273**  |
| small_4      |     77 |     26 |      32 |              **18**  |               28 |
| small_5      |    474 |    563 |     307 |                 434  |         **288**  |
| medium_1     |     69 |     24 |      29 |              **16**  |               19 |
| medium_2     |    216 |    219 |     137 |                 225  |         **124**  |
| medium_3     |    435 |    498 |     285 |                 456  |         **284**  |
| medium_4     |     78 |     27 |      32 |              **19**  |               29 |
| medium_5     |    475 |    560 |     305 |                 433  |         **293**  |
| large_1      |     67 |     24 |      31 |              **16**  |               20 |
| large_2      |    217 |    218 |     138 |                 219  |         **129**  |
| large_3      |    445 |    512 |     292 |                 465  |         **284**  |
| large_4      |     76 |     26 |      30 |              **17**  |               29 |
| large_5      |    783 |    962 |     511 |                 781  |         **502**  |

## Key Findings

1. **persist dominates encoding**, especially on composite values (dicts, lists, structures). On large composites it's 1.6-1.75x faster than second place. It wins 13/24 encoding cases.

2. **flatparse+BSB dominates decoding**, winning 14/24 cases. It's particularly strong on composite values.

3. **bytebuild+bytesmith wins both directions on small scalars** (15-34 ns range) but falls apart on composites, becoming one of the slowest encoders on mediumDict and bigNode.

4. **binary is consistently last** in both directions, roughly 1.8x slower than the leader on average. This is the current default backend.

5. **cereal decoding is surprisingly bad on composites** -- worse than binary on mediumDict (1368 vs 1100 ns) and bigNode (997 vs 812 ns).

6. The spread between best and worst reaches **4.4x** on scalar decoding (bytebuild+bytesmith 18 ns vs binary 78 ns).

## Recommendation: persist as the single backend

Two viable strategies:

### Option A: persist for both directions (recommended)

- 1st in encoding (156 ns geo mean)
- 3rd in decoding (108 ns geo mean), only 19% behind the leader
- One code path, fewer dependencies, simpler to maintain and debug

### Option B: persist encode + flatparse+BSB decode

- Best performance in both directions
- Two code paths and two library dependencies to maintain
- The correctness checks already verify both produce identical wire format

### Why persist alone is sufficient

Neo4j drivers are read-heavy (many RECORD messages per query), so decoding matters more. But even in the worst case, the 19% decode gap translates to ~0.18ms per 10,000 records. Network latency for a single BOLT round trip is 0.5-5ms. **Serialization is never the bottleneck** -- the split strategy optimizes something that doesn't matter in practice.

The split strategy can always be adopted later since the backend modules are already isolated behind a common interface.

## Reproducing

```bash
./run-bench.sh 42
```

Raw results are in `2026-02-10_00-28-05/` (CSV, JSON, full log).
