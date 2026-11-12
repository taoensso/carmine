<a href="https://www.taoensso.com/clojure" title="More stuff by @ptaoussanis at www.taoensso.com"><img src="https://www.taoensso.com/open-source.png" alt="Taoensso open source" width="340"/></a>  
[**API**][cljdoc] | [**Wiki**][GitHub wiki] | Latest releases: [v3.8.1](../../releases/tag/v3.8.1) (2026-12-08) / [v4.0.0-alpha1](../../releases/tag/v4.0.0-alpha1) (2026-12-08)

[![Main tests][Main tests SVG]][Main tests URL]
[![Graal tests][Graal tests SVG]][Graal tests URL]

# Carmine

### [Redis](https://en.wikipedia.org/wiki/Redis) client + message queue for Clojure

Redis and Clojure are individually awesome, and **even better together**.

Carmine is a mature Redis client for Clojure that offers an idiomatic Clojure API with plenty of **speed**, **power**, and **ease-of-use**.

## Why Carmine?

- High-performance **pure-Clojure** library
- [Fully documented API](https://cljdoc.org/d/com.taoensso/carmine/CURRENT/api/taoensso.carmine) with support for the **latest Redis commands and features**
- Easy-to-use, production-ready **connection pooling**
- Auto **de/serialization** of Clojure data types via [Nippy](https://www.taoensso.com/nippy)
- Fast, simple [message queue](../../wiki/3-Message-queue) API
- Fast, simple [distributed lock](https://cljdoc.org/d/com.taoensso/carmine/CURRENT/api/taoensso.carmine.locks) API

## Version 4

The next generation of Carmine is now available as a **preview** for early testing and feedback. Highlights:

- Improved connection API with **Redis Sentinel** and **Redis Cluster** support
- Modern core with **RESP3** protocol support
- Numerous API, reliability, and efficiency improvements

For more info: [v4 preview guide](../../wiki/5-Carmine-v4) |
[v4 API](https://cljdoc.org/d/com.taoensso/carmine/4.0.0-alpha1/api/taoensso.carmine-v4)

From v4, Carmine ships **two coexisting APIs** in one artifact:

| API | Namespace             | Status                    | Available in artifacts  |
| --- | --------------------- | ------------------------- | ----------------------- |
| v3  | `taoensso.carmine`    | Mature, stable            | `v4.x`, `v3.x`          |
| v4  | `taoensso.carmine-v4` | Preview, may still change | `v4.x`                  |

**Both APIs** will be maintained and supported moving forward under the `v4.x` artifact line.

### Which artifact to use?

- No interest in the v4 API? Keep using the `v3.x` artifact for now.
- Want to try the v4 API? Use the `v4.x` artifact. It includes both the preview v4 API *and* the stable v3 API. You can mix and match APIs.

## Compatibility

| Redis flavour                                                                             | Features                            | Carmine v3 | Carmine v4 (preview) |
| :---------------------------------------------------------------------------------------- | :---------------------------------- | :--------: | :------------------: |
| Single node                                                                               | Simplest setup                      | ✅          | ✅                    |
| Redis [Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/) | High availability                   | -          | ✅                    |
| Redis [Cluster](https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/)   | High availability, sharding         | -          | ✅ ([partial][v4 limitations])  |
| Redis [Enterprise](https://redis.io/docs/latest/operate/rs/)                              | High availability, sharding         | ✅          | ✅                    |
| Redis [Cloud](https://redis.io/cloud/)                                                    | High availability, sharding, hosted | ✅          | ✅                    |

## Documentation

- [Wiki][GitHub wiki] (getting started, usage, etc.)
- API reference via [cljdoc][cljdoc]
- Support: [GitHub issues][]

## Funding

You can [help support][sponsor] continued work on this project and [others][my work], thank you!! 🙏

## License

Copyright &copy; 2014-2026 [Peter Taoussanis][].  
Licensed under [EPL 1.0](LICENSE.txt) (same as Clojure).

<!-- Common -->

[GitHub releases]: ../../releases
[GitHub issues]:   ../../issues
[GitHub wiki]:     ../../wiki
[v4 limitations]:  ../../wiki/5-Carmine-v4#limitations

[Peter Taoussanis]: https://www.taoensso.com
[sponsor]:          https://www.taoensso.com/sponsor
[my work]:          https://www.taoensso.com/clojure-libraries

<!-- Project -->

[cljdoc]: https://cljdoc.org/d/com.taoensso/carmine/

[Clojars SVG]: https://img.shields.io/clojars/v/com.taoensso/carmine.svg
[Clojars URL]: https://clojars.org/com.taoensso/carmine

[Main tests SVG]:  https://github.com/taoensso/carmine/actions/workflows/main-tests.yml/badge.svg
[Main tests URL]:  https://github.com/taoensso/carmine/actions/workflows/main-tests.yml
[Graal tests SVG]: https://github.com/taoensso/carmine/actions/workflows/graal-tests.yml/badge.svg
[Graal tests URL]: https://github.com/taoensso/carmine/actions/workflows/graal-tests.yml
