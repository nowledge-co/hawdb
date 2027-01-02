# Pinned Jieba dictionary

`jieba-0.11.0.dict.txt.zst` contains the unmodified `dict.txt` from
[Jieba 0.11.0](https://github.com/messense/jieba-rs/blob/3a0d75cf7455e2006330a5b4e94156da272cd7b9/jieba/src/data/dict.txt).
The original MIT license is preserved in [LICENSE.jieba-rs](LICENSE.jieba-rs).
HawDB's own source remains Apache-2.0; the Search package declares both licenses
because this resource is distributed inside its archive.

| Property | Value |
| --- | --- |
| Original bytes | 5,071,843 |
| Distinct dictionary entries | 349,045 |
| Total entry frequency | 60,101,964 |
| Original SHA-256 | `139519822fe8ab9e10d9d07e68ea0451045380aedaf54ecc51e2a28c6b42a13f` |
| Compressed bytes | 1,639,580 |
| Compressed SHA-256 | `ec89d4bfc772e5b2d7f1f3ea9bec588e38984999d05a9b0f2462145f854a2be2` |

To regenerate the resource in this directory, use the Zstd 1.5.7 CLI and the
pinned upstream `dict.txt`. Pipe the input so the encoder emits a streaming
frame without a content size. Level 19 is used only during regeneration.
The 2 MiB window bounds the decoder's history.

```sh
cat dict.txt | zstd -19 --zstd=wlog=21 -qc > jieba-0.11.0.dict.txt.zst
zstd -dc jieba-0.11.0.dict.txt.zst | cmp - dict.txt
shasum -a 256 dict.txt jieba-0.11.0.dict.txt.zst
```

Verify both hashes against the table above. The decompressed bytes, including
word order, frequencies and tags, define dictionary identity.
Jieba 0.11.0's public
`with_dict` loader receives a streaming decoder over the embedded resource.
There is no runtime filesystem access, download, process or environment setting.
The decoded source is not retained alongside the dictionary structures.

Jieba's `default-dict` feature is disabled. That feature otherwise selects
include-flate's older Zstd dependency even when HawDB already uses a patched
version. No Cargo patch or advisory exclusion is needed, including for a
downstream consumer of the published Search crate.

The analyzer version remains unchanged: the Jieba release, dictionary and HMM
algorithms have not changed. Tests verify the complete decompressed digest and
48 token/offset cases recorded from the unmodified upstream loader. The
[manual component probe](../../../../docs/benchmarks/jieba_dictionary_loading_2026_10_27/README.md)
records the complete dictionary-word comparison, mixed phrases, initialization
allocations and the original level-0 encoding. Its baseline dependencies are isolated
outside the production workspace and package archives.
