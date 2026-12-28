# Data

The data Autobahn|Testsuite's sections 12 and 13 take their compressed messages from, its `WS_COMPRESSION_TESTDATA`, as its `crossbario/autobahn-testsuite` image ships them in `autobahntestsuite/testdata`:

| File | Bytes | SHA-1 | Sent as | Cases |
| --- | --- | --- | --- | --- |
| `data1.json` | 194,056 | `29a6391ee3ef8be4e76625707124af339ccc73bb` | text | 12.1, 13 |
| `pg2229.txt` | 222,218 | `92183e58d19126b4caf19fafd78ef4511b3260c8` | binary | 12.3 |
| `data1.html` | 263,647 | `1fdd46e75af0e5e5f246b2b1cf0956b1bb2e4a75` | text | 12.4 |

`data1.json` and `data1.html` are Autobahn's own reports, Apache-2.0, as `license-autobahn.md` says. `pg2229.txt` is Goethe's Faust from Project Gutenberg, whose licence it includes.

Autobahn's other two files, `lena512.bmp` for 12.2 and `10.1.1.105.5439.pdf` for 12.5, are a photograph and a paper whose copyrights do not allow the suite to redistribute them. `src/model/data.rs` generates data in their place, of the same sizes and of a similar character: a greyscale bitmap of 512 by 512 pixels with smooth shading and noise, and PDF objects with text and streams of pseudo-random bytes, which DEFLATE compresses at zlib's default level to about 85% and 75% of their size, as it does Autobahn's files. Their SHA-1 hashes are `208c9ec2a03c8aa87b3dc60be02c7fa376261f0c` and `f0b5db824646ccbdf04340b77afeb345346135e6`.
