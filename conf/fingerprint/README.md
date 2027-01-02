# wreq-util emulation profiles → cray fingerprint TOML

[Читать на русском](README.ru.md)

A set of ready-made TLS/HTTP2 profiles for the `tls` and `http2` layers.

This is **not a copy of wreq**. The values (ciphers, curves, extension order,
SETTINGS, headers) are ported from
[wreq-util](https://github.com/0x676e67/wreq-util) (`src/emulate/profile`),
where they were matched against live browsers — but beyond that these are
standalone TOML profiles in cray's own format
(`layers/src/profiles/{tls.rs,http2.rs,headers.rs}` → TlsConfig /
Http2Config / headers profiles). The cray
settings format is deliberately custom and flexible: any profile field can be
edited by hand without deferring to wreq. The profiles themselves exist for
convenience — they are presets and starting points, not a hard dependency:
if you need your own fingerprint, take the closest file and tweak the values
however you like.

> **⚠ Generated files.** Every `.toml` here was produced by `tools/gen.py`
> from the wreq-util sources: nobody wrote them by hand or captured them from
> real browsers. The converter is not perfect, so individual values may contain
> mistakes or typos. The test below only proves that a profile is accepted by
> `Engine::build`, not that the fingerprint matches the real browser. Compare a
> profile with a real capture before relying on it, and fix systematic problems
> in `tools/gen.py`.

## Structure

    conf/fingerprint/<browser>/<profile>/
        tls.toml     → TLS part (TlsConfig)
        http2.toml   → HTTP/2 connection fingerprint only (Http2Config:
                        SETTINGS, priorities, pseudo-header order)
        headers.toml → HTTP headers (headers_order/[http_headers])

Layers take the two files separately: `config` points at the fingerprint
(`http2.toml`), `headers` at the headers file. The plain `http2` layer
parses headers as flat (`HttpHeadersConfig`); `xhttp2` additionally
understands per-leg `[uplink]`/`[downlink]` sections (`Xh2HeadersConfig`).

Folder names = module ids in wreq-util
(`chrome.rs`, `firefox.rs`, `safari.rs`, `opera.rs`, `okhttp.rs`).
Alias modules (e.g. `v133 → v132::build_emulation`) inherit TLS and SETTINGS
from the root profile but have their own UA/headers. Edge lives in `chrome/`
(next to the root versions), Opera is a separate folder.

## Profile counts

| folder   | profiles | contents                                             |
|----------|----------|------------------------------------------------------|
| chrome/  | 65       | v100..v154 + edge101..edge148                         |
| firefox/ | 21       | ff109..ff152, ff_android_135, ff_private_*            |
| safari/  | 29       | safari15_3..safari26_4, safari_ios_*, safari_ipad_*   |
| opera/   | 16       | opera116..opera131                                    |
| okhttp/  | 8        | okhttp3_9..okhttp5                                    |

## How to validate

    cargo test -p cray-layers --test profiles
    # the generated_wreq_emulation_profiles_are_accepted test runs every
    # folder through the full Engine::build

    # and, against the live tls.peet.ws (manual, not CI — needs network):
    cargo run -p cray --bin fingerprint_peet
    # compares JA4/Akamai hashes with tools/wreq_expected.json; profiles
    # missing from that JSON are simply collected with --all

### Live checker: `fingerprint_peet`

`cargo run -p cray --bin fingerprint_peet` (source:
`cray/src/bin/fingerprint_peet.rs`) goes beyond "profile builds": for each
profile it generates a plain branch chain as TOML
(`tcp -> tls -> http2`, unary GET), builds it through the engine, sends one
request to `https://tls.peet.ws/api/all`, reads the JSON answer (the unary
layer glues multi-frame bodies into one response) and compares the captured
`tls.ja4` and `http2.akamai_fingerprint_hash` against the expected hashes.

Expected hashes live in [`tools/wreq_expected.json`](../../tools/wreq_expected.json):
95 entries (`family`, `test`, `emulation`, `ja4` list, `akamai_hash`), taken
from wreq's own emulation test expectations. 44 profiles on disk are not in
that file yet (newer Chrome/Edge, Safari 26.x, some Firefox/OkHttp) — with
`--all` they are printed as `COLLECT` instead of checked, so you can harvest
their hashes and append entries to the JSON by hand.

Flags:

- `--only chrome/v100` — substring filter on the profile path;
- `--all` — every profile folder on disk, not just the JSON-covered ones;
- `--delay-ms 1500` — pause between profiles (default 1000; tls.peet.ws
  rate-limits bursts into TLS timeouts);
- `--timeout-secs 30` — per-profile timeout (default 20);
- `--http-connect 127.0.0.1:10811` — route tcp through an HTTP CONNECT proxy
  (an `http-proxy` layer is inserted before `tls` in the generated chain);
- `--dump-extensions` — also print the ClientHello extension list captured
  by peet, handy when a JA4_c mismatch needs debugging;
- `--fingerprint-root` / `--expected` — alternate profile tree / hashes file.

Exit code is non-zero if any checked profile fails or errors. Note on
priorities: peet and tls.browserleaks.com (where the expected hashes were
captured) render the Akamai priority segment differently —
`stream:exclusive:depends:weight` vs `stream:weight`. The checker accepts
either rendering of the same wire string, so profiles with explicit
PRIORITY frames (Firefox H2_2) still pass.

Current status: all 95 JSON-covered profiles pass, and the remaining 44
capture cleanly with `--all` (verified through a local CONNECT proxy).

## Conversion notes

Fields that cannot be expressed in the cray schema are marked with `# NOTE:`
comments right in the files. There are few of them:

- `TLS_AES_128_CCM_SHA256` / `TLS_AES_256_CCM_8_SHA256` (okhttp3_13) were
  dropped: btls BoringSSL does not support them.
- `pre_shared_key` (PSK) is not expressible: it needs a client session cache,
  which neither btls nor cray has yet (the generator only prints a console
  note about it; nothing is written into the profile).
- `random_aes_hw_override` (firefox) is a fork-btls API with no equivalent
  here. (`aes_hw_override` itself is parsed but a no-op: newer BoringSSL
  removed `SSL_CTX_set_aes_hw_override`; see [tls.md](../../docs/eng/transport/tls.md).)
- `connection_window_update` = `initial_connection_window_size - 65535`
  (the cray field is the WINDOW_UPDATE size, not the full window).
- `enable_push` is optional in `[settings]`; when wreq does not set it
  (i.e. never sends it in SETTINGS), the generator writes a formal `true`
  but leaves it out of `settings_order`, so the builder never sends it.
- `enable_connect_protocol` / `no_rfc7540_priorities` are present in
  `settings_order` without values in every family (same as wreq — an id
  without a value is not sent); only Safari 18+ assigns a value (both `true`).

Everything else from the old "missing" list is now supported by the schema:
`key_shares`, `min_tls_version`/`max_tls_version`, `alps_use_new_codepoint`,
`trust_anchors` (sorted/shuffled), ML-DSA sigalgs (`mldsa44/65/87` on
Chrome 150+; btls is taken from git `0x676e67/btls` for this),
`grease_sigalgs_enabled` (Chrome 152+), ECH GREASE (`enable_ech_grease`),
`enable_ech` (real ECH with GREASE fallback), `psk_dhe_ke`, explicit
`initial_stream_id`, `priority_frames`, ALPS. Note
Safari really sends a duplicate `rsa_pss_rsae_sha384` sigalg — the generator
preserves it on purpose; JA4 counts it twice.

Chrome/Edge, Firefox and Opera profiles get both `enable_ech = true` and
`enable_ech_grease = true`: like real browsers they use a real ECH config when
DNS returns one and fall back to GREASE otherwise. wreq itself only exposes
`enable_ech_grease`; `enable_ech` is added by `tools/gen.py`. Safari and OkHttp
profiles leave ECH disabled (wreq does not configure it for them).

## Generation

The profiles are generated from the wreq-util sources:

    tools/fetch_wreq_profiles.sh   # copies src/emulate/profile into tools/profile/
    python3 tools/gen.py           # parses the Rust sources, writes conf/fingerprint/**

`fetch_wreq_profiles.sh` takes wreq-util at a pinned revision
(`917d2581d6761a94db66466caa6c2eb4d4cdbd43`, the one the committed files were
generated from); pass another commit or tag as the first argument to try a
newer one. `tools/profile/` is git-ignored and is not part of this repository.
Hand-editing the files is fine and expected — but regenerating wipes manual
edits, so persistent differences should go into `tools/gen.py` instead.

## License and attribution

The profile values come from [wreq-util](https://github.com/0x676e67/wreq-util),
© 0x676e67. At the pinned revision it is released under the Apache License 2.0;
older releases (for example 3.0.0-rc.x) were LGPL-3.0, so check the license of
the revision you generate from. Cray itself is GPL-3.0, which Apache-2.0 code
is compatible with. If you redistribute these files, keep this attribution.
