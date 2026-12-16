# Changelog

## [3.3.0](https://github.com/flowcore-io/flowcore-pathways/compare/v3.2.1...v3.3.0) (2026-12-16)


### Features

* report per-event redelivery outcomes in virtual pathways ([#141](https://github.com/flowcore-io/flowcore-pathways/issues/141)) ([10f37d2](https://github.com/flowcore-io/flowcore-pathways/commit/10f37d2f5193d3f1242f0c6fb22e591a2e971e82))


### Bug Fixes

* **pump:** keep SDK reads off the ingestion endpoint ([4ebfcaf](https://github.com/flowcore-io/flowcore-pathways/commit/4ebfcafa2dd5437b4699a765a454117755fc8a1c))
* **pump:** keep SDK reads off the ingestion endpoint ([6c17ad2](https://github.com/flowcore-io/flowcore-pathways/commit/6c17ad2d538987cda95b509d8ec6940cf60c67d4))

## [3.2.1](https://github.com/flowcore-io/flowcore-pathways/compare/v3.2.0...v3.2.1) (2026-12-14)


### Bug Fixes

* preserve and expose pathway display metadata ([#139](https://github.com/flowcore-io/flowcore-pathways/issues/139)) ([5db0385](https://github.com/flowcore-io/flowcore-pathways/commit/5db0385fab84cf5322a43d1e4f713bfec72605e3))

## [3.2.0](https://github.com/flowcore-io/flowcore-pathways/compare/v3.1.0...v3.2.0) (2026-12-14)


### Features

* **pathways:** opt in to webhook splitting for single writes ([#137](https://github.com/flowcore-io/flowcore-pathways/issues/137)) ([2d84637](https://github.com/flowcore-io/flowcore-pathways/commit/2d84637a4fbf4478d60194aedb3205dca8cbf384))

## [3.1.0](https://github.com/flowcore-io/flowcore-pathways/compare/v3.0.3...v3.1.0) (2026-11-18)


### Features

* expose a source factory for pathway pumps ([5031dbe](https://github.com/flowcore-io/flowcore-pathways/commit/5031dbe6807e940065e7bcfff791dd065cd2bbca))
* expose a source factory for pathway pumps ([637f2c8](https://github.com/flowcore-io/flowcore-pathways/commit/637f2c88ae3695410915e9b06144b39842269f34))

## [3.0.3](https://github.com/flowcore-io/flowcore-pathways/compare/v3.0.2...v3.0.3) (2026-11-01)


### Bug Fixes

* **pump:** recover partially started sources with bounded retries ([485e96f](https://github.com/flowcore-io/flowcore-pathways/commit/485e96f15435327c57f862cb8863c0d3db786fb6))
* **pump:** retry leader and source bootstrap failures ([7c1a5f1](https://github.com/flowcore-io/flowcore-pathways/commit/7c1a5f1760701c9918aaab7c33aa265df2ab142a))

## [3.0.2](https://github.com/flowcore-io/flowcore-pathways/compare/v3.0.1...v3.0.2) (2026-10-08)


### Bug Fixes

* reclaim expired Bun completion markers and share KV initialization ([3169782](https://github.com/flowcore-io/flowcore-pathways/commit/3169782b54b0fc027823a6d5ea5357a43e49d62b))
* reclaim expired Bun completion markers and share KV initialization ([6098547](https://github.com/flowcore-io/flowcore-pathways/commit/60985470d988e1a1ad54642ac6f246e2a7230712))

## [3.0.1](https://github.com/flowcore-io/flowcore-pathways/compare/v3.0.0...v3.0.1) (2026-10-08)


### Bug Fixes

* **pathways:** log successful event processing at debug ([9b3da4a](https://github.com/flowcore-io/flowcore-pathways/commit/9b3da4ab8e8e4e73c34fcce724e6122f7680ad2b))
* **pathways:** log successful event processing at debug ([2d5d5bd](https://github.com/flowcore-io/flowcore-pathways/commit/2d5d5bdc848bd177977afd59809312a470635e84))

## [3.0.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.10.4...v3.0.0) (2026-10-04)


### ⚠ BREAKING CHANGES

* **pathways:** Handler failures no longer write processed receipts after maxRetries on any pathway. Consumers must define poison-event handling before upgrading.

### Bug Fixes

* **pathways:** address recovery compatibility and lock-wait review ([916bd3e](https://github.com/flowcore-io/flowcore-pathways/commit/916bd3e9d3b177d3ef110039350efb3c04159218))
* **pathways:** recover failed chunks without false acknowledgements ([a6109d3](https://github.com/flowcore-io/flowcore-pathways/commit/a6109d3436992adff43abb2187597e235b8b246e))

## [2.10.4](https://github.com/flowcore-io/flowcore-pathways/compare/v2.10.3...v2.10.4) (2026-09-25)


### Bug Fixes

* dispatch pump batches concurrently ([8186332](https://github.com/flowcore-io/flowcore-pathways/commit/8186332fef2aeff7d32ea90fe6d15528404fb96c))
* **pump:** dispatch reserved batches concurrently ([4405688](https://github.com/flowcore-io/flowcore-pathways/commit/4405688e88118960cb172deaa9e6cfe9b52ad572))

## [2.10.3](https://github.com/flowcore-io/flowcore-pathways/compare/v2.10.2...v2.10.3) (2026-09-24)


### Bug Fixes

* forward base URL to data pump source ([3919e37](https://github.com/flowcore-io/flowcore-pathways/commit/3919e3717df6535a188badc0f3ee2c31567e0d12))

## [2.10.2](https://github.com/flowcore-io/flowcore-pathways/compare/v2.10.1...v2.10.2) (2026-09-24)


### Bug Fixes

* **deps:** require data-pump 0.23.3 ([e2dedee](https://github.com/flowcore-io/flowcore-pathways/commit/e2dedee19af646da07297c27a12dfb0f965dd3ca))
* **deps:** require data-pump 0.23.3 ([6bd6252](https://github.com/flowcore-io/flowcore-pathways/commit/6bd625231d8ca262adf36edc0758d38c2479adc5))

## [2.10.1](https://github.com/flowcore-io/flowcore-pathways/compare/v2.10.0...v2.10.1) (2026-09-17)


### Bug Fixes

* **postgres:** sweep expired pathway state and chunk parts at most once per minute ([#116](https://github.com/flowcore-io/flowcore-pathways/issues/116)) ([77a7fd2](https://github.com/flowcore-io/flowcore-pathways/commit/77a7fd26557cbedce34fd17fd91a35ee7a7f7eae))

## [2.10.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.9.0...v2.10.0) (2026-09-16)


### Features

* **pathways:** restore the delivery pause from the control plane ([#114](https://github.com/flowcore-io/flowcore-pathways/issues/114)) ([a781c7a](https://github.com/flowcore-io/flowcore-pathways/commit/a781c7abe27e5d7d7dc50fcb935b2cd7e80d19d5))

## [2.9.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.8.0...v2.9.0) (2026-09-15)


### Features

* **pathways:** pause and resume delivery from the control plane ([#112](https://github.com/flowcore-io/flowcore-pathways/issues/112)) ([4af2989](https://github.com/flowcore-io/flowcore-pathways/commit/4af2989116668a91754c136a05228a22cd03798d))

## [2.8.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.7.0...v2.8.0) (2026-09-14)


### Features

* **pathways:** automatic chunking of oversized events with durable reassembly ([#110](https://github.com/flowcore-io/flowcore-pathways/issues/110)) ([256f531](https://github.com/flowcore-io/flowcore-pathways/commit/256f531dcbe2b37c27445be3c6d03fe1eed23845))

## [2.7.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.6.0...v2.7.0) (2026-08-31)


### Features

* **pathways:** parallelize provisioning with retries ([#108](https://github.com/flowcore-io/flowcore-pathways/issues/108)) ([b548e04](https://github.com/flowcore-io/flowcore-pathways/commit/b548e04d37f04c244e991eefbf43e44576451e45))

## [2.6.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.5.5...v2.6.0) (2026-08-27)


### Features

* **pathways:** configurable state prefix for pathway state ([#106](https://github.com/flowcore-io/flowcore-pathways/issues/106)) ([dd0dc5d](https://github.com/flowcore-io/flowcore-pathways/commit/dd0dc5d1e1799be74cf20a87db8760a4ca9ed02d))

## [2.5.5](https://github.com/flowcore-io/flowcore-pathways/compare/v2.5.4...v2.5.5) (2026-08-16)


### Bug Fixes

* **pathways:** never register a pathway instance in development ([#104](https://github.com/flowcore-io/flowcore-pathways/issues/104)) ([a23d743](https://github.com/flowcore-io/flowcore-pathways/commit/a23d7431d8931a82f8a4c63b0016063b25bf803a))

## [2.5.4](https://github.com/flowcore-io/flowcore-pathways/compare/v2.5.3...v2.5.4) (2026-08-16)


### Bug Fixes

* **pump:** forward the notifier type discriminator to the data pump ([#102](https://github.com/flowcore-io/flowcore-pathways/issues/102)) ([34e5c3c](https://github.com/flowcore-io/flowcore-pathways/commit/34e5c3cb7c19caddd6464c1d2f6def4157f7e459))

## [2.5.3](https://github.com/flowcore-io/flowcore-pathways/compare/v2.5.2...v2.5.3) (2026-08-13)


### Bug Fixes

* **encryption:** decrypt cluster-routed payloads exactly once ([#100](https://github.com/flowcore-io/flowcore-pathways/issues/100)) ([1ae1cfe](https://github.com/flowcore-io/flowcore-pathways/commit/1ae1cfe8e31e94c3f678c5f0deca642c06ecf47e))

## [2.5.2](https://github.com/flowcore-io/flowcore-pathways/compare/v2.5.1...v2.5.2) (2026-08-06)


### Bug Fixes

* **ci:** use supported npm trusted publish runtime ([#98](https://github.com/flowcore-io/flowcore-pathways/issues/98)) ([4ceddbe](https://github.com/flowcore-io/flowcore-pathways/commit/4ceddbead0b7d537dc1bc19cfed42d9d9cfb9660))

## [2.5.1](https://github.com/flowcore-io/flowcore-pathways/compare/v2.5.0...v2.5.1) (2026-08-06)


### Bug Fixes

* **ci:** stop upgrading npm beyond node support ([#96](https://github.com/flowcore-io/flowcore-pathways/issues/96)) ([9cf2bb9](https://github.com/flowcore-io/flowcore-pathways/commit/9cf2bb99dec8a5f1b3177af60299bb732e09437f))

## [2.5.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.4.6...v2.5.0) (2026-07-03)


### Features

* add encrypted pathway payload envelopes ([#94](https://github.com/flowcore-io/flowcore-pathways/issues/94)) ([1a12521](https://github.com/flowcore-io/flowcore-pathways/commit/1a12521e42be2688ad650b845c2ef8b533a55230))

## [2.4.6](https://github.com/flowcore-io/flowcore-pathways/compare/v2.4.5...v2.4.6) (2026-06-23)


### Bug Fixes

* consume npm @flowcore/data-pump + @flowcore/sdk (drop frozen JSR copies) ([#92](https://github.com/flowcore-io/flowcore-pathways/issues/92)) ([58403d1](https://github.com/flowcore-io/flowcore-pathways/commit/58403d1881f50316b6705e760273d1db1525d456))

## [2.4.5](https://github.com/flowcore-io/flowcore-pathways/compare/v2.4.4...v2.4.5) (2026-06-10)


### Bug Fixes

* **pump:** vendor @flowcore/data-pump 0.21.4 (hung-connect self-heal) ([#90](https://github.com/flowcore-io/flowcore-pathways/issues/90)) ([7a9dbbb](https://github.com/flowcore-io/flowcore-pathways/commit/7a9dbbb2d68cf572d407c84158249afb33089b12))

## [2.4.4](https://github.com/flowcore-io/flowcore-pathways/compare/v2.4.3...v2.4.4) (2026-06-02)


### Bug Fixes

* demote lifecycle logs ([#88](https://github.com/flowcore-io/flowcore-pathways/issues/88)) ([67ce6f8](https://github.com/flowcore-io/flowcore-pathways/commit/67ce6f858108c4124887aa4778a5fa3c6c4dffcd))

## [2.4.3](https://github.com/flowcore-io/flowcore-pathways/compare/v2.4.2...v2.4.3) (2026-05-18)


### Bug Fixes

* **builder:** provision() respects autoProvision + per-call override ([#86](https://github.com/flowcore-io/flowcore-pathways/issues/86)) ([589f0c4](https://github.com/flowcore-io/flowcore-pathways/commit/589f0c45f41b54983541a0b55c996ccf7aeb658d))

## [2.4.2](https://github.com/flowcore-io/flowcore-pathways/compare/v2.4.1...v2.4.2) (2026-05-05)


### Bug Fixes

* **pump:** preserve factory arity 2 so per-pumpGroup state managers are honored ([#84](https://github.com/flowcore-io/flowcore-pathways/issues/84)) ([a082767](https://github.com/flowcore-io/flowcore-pathways/commit/a0827678a2fc5c72ed7328212c566cb9514c16cc))

## [2.4.1](https://github.com/flowcore-io/flowcore-pathways/compare/v2.4.0...v2.4.1) (2026-05-05)


### Bug Fixes

* **pump:** forward pulse pathwayId unmodified — strip ::flowType::pumpGroup suffix ([#82](https://github.com/flowcore-io/flowcore-pathways/issues/82)) ([4c9c380](https://github.com/flowcore-io/flowcore-pathways/commit/4c9c380ac2955206f5437e622b1e20d758b8e14c))

## [2.4.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.3.0...v2.4.0) (2026-05-04)


### Features

* **pump:** add pumpGroup to register() for splitting event types across pumps ([#80](https://github.com/flowcore-io/flowcore-pathways/issues/80)) ([c382ee6](https://github.com/flowcore-io/flowcore-pathways/commit/c382ee6332071b7a10f3146a0c21090d614a7f6a))

## [2.3.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.2.0...v2.3.0) (2026-05-04)


### Features

* **builder:** add subscribe flag to register() for write-only pathways ([#78](https://github.com/flowcore-io/flowcore-pathways/issues/78)) ([6db013e](https://github.com/flowcore-io/flowcore-pathways/commit/6db013e592148d6d49faff9324f4798717365be6))

## [2.2.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.1.0...v2.2.0) (2026-04-30)


### Features

* add pathway provisioning failure modes ([993d133](https://github.com/flowcore-io/flowcore-pathways/commit/993d1339f326182520eab984965ecfe51d6e8440))

## [2.1.0](https://github.com/flowcore-io/flowcore-pathways/compare/v2.0.1...v2.1.0) (2026-04-17)


### Features

* per-flow-type concurrency + granular autoProvision + env-aware pathwayMode ([#75](https://github.com/flowcore-io/flowcore-pathways/issues/75)) ([7602908](https://github.com/flowcore-io/flowcore-pathways/commit/76029083a16c0a349afe85533fe70e5ae1d6020e))

## [2.0.1](https://github.com/flowcore-io/flowcore-pathways/compare/v2.0.0...v2.0.1) (2026-04-13)

### Bug Fixes

- avoid virtual auto-provision startup deadlock ([#73](https://github.com/flowcore-io/flowcore-pathways/issues/73))
  ([d6d866c](https://github.com/flowcore-io/flowcore-pathways/commit/d6d866cf814ab963ef1f9f42b0d35d12c8a486d9))

## [2.0.0](https://github.com/flowcore-io/flowcore-pathways/compare/v1.0.0...v2.0.0) (2026-04-13)

### ⚠ BREAKING CHANGES

- make auto-provision runtime-aware ([#71](https://github.com/flowcore-io/flowcore-pathways/issues/71))

### Features

- make auto-provision runtime-aware ([#71](https://github.com/flowcore-io/flowcore-pathways/issues/71))
  ([1e82da2](https://github.com/flowcore-io/flowcore-pathways/commit/1e82da2979c8c414cdf2f1b82750a0ced6994129))

## [1.0.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.24.0...v1.0.0) (2026-04-10)

### ⚠ BREAKING CHANGES

- poll-based command queue for virtual pathway resets
  ([#69](https://github.com/flowcore-io/flowcore-pathways/issues/69))

### Features

- poll-based command queue for virtual pathway resets
  ([#69](https://github.com/flowcore-io/flowcore-pathways/issues/69))
  ([133b047](https://github.com/flowcore-io/flowcore-pathways/commit/133b0471c38a28011ad89e2ec7c86ba50be74839))

## [0.24.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.23.1...v0.24.0) (2026-04-08)

### Features

- configurable log levels for pulse and provision events
  ([#67](https://github.com/flowcore-io/flowcore-pathways/issues/67))
  ([214752f](https://github.com/flowcore-io/flowcore-pathways/commit/214752fcddd4d84ab9305208fc043adc91e3bef5))

## [0.23.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.23.0...v0.23.1) (2026-04-07)

### Bug Fixes

- pulseUrl default should be base URL not full endpoint path
  ([#65](https://github.com/flowcore-io/flowcore-pathways/issues/65))
  ([a003536](https://github.com/flowcore-io/flowcore-pathways/commit/a00353689bdbd25e359195bb786f45e9137772d6))

## [0.23.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.22.1...v0.23.0) (2026-04-07)

### Features

- add pathwayLabels for virtual pathway metadata ([#63](https://github.com/flowcore-io/flowcore-pathways/issues/63))
  ([8f0048a](https://github.com/flowcore-io/flowcore-pathways/commit/8f0048a74f3d89f5ace47fa68e160fd880799d33))

## [0.22.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.22.0...v0.22.1) (2026-04-07)

### Bug Fixes

- format ApiKey header as keyId:fullKey for CP auth ([#61](https://github.com/flowcore-io/flowcore-pathways/issues/61))
  ([e49c17a](https://github.com/flowcore-io/flowcore-pathways/commit/e49c17a8ca6cd8e38150222a8ceaa6e77fca1f69))

## [0.22.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.21.1...v0.22.0) (2026-04-02)

### Features

- auto-provisioned virtual pathways with pulse + reset
  ([#59](https://github.com/flowcore-io/flowcore-pathways/issues/59))
  ([82ff956](https://github.com/flowcore-io/flowcore-pathways/commit/82ff9563abd7a82bc4ec28943794c6528fe7a009))

## [0.21.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.21.0...v0.21.1) (2026-03-31)

### Bug Fixes

- restart individual flow type pumps on error with exponential backoff
  ([#57](https://github.com/flowcore-io/flowcore-pathways/issues/57))
  ([2644e71](https://github.com/flowcore-io/flowcore-pathways/commit/2644e711713fe1694522a95708e37de3872008f0))

## [0.21.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.20.1...v0.21.0) (2026-03-30)

### Features

- bump SDK + data-pump for fc_ key websocket support ([#55](https://github.com/flowcore-io/flowcore-pathways/issues/55))
  ([7e0676f](https://github.com/flowcore-io/flowcore-pathways/commit/7e0676f8e2685c8049ae4305bb1c6932834b5abc))

## [0.20.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.20.0...v0.20.1) (2026-03-27)

### Bug Fixes

- use explicit pulse URL instead of baseUrl for pulse reporting
  ([4605c34](https://github.com/flowcore-io/flowcore-pathways/commit/4605c34426804c5fb6081bbe0463dee50cea13d1))

## [0.20.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.19.0...v0.20.0) (2026-03-26)

### Features

- wire pulse config through PathwayPump to FlowcoreDataPump
  ([c0aa851](https://github.com/flowcore-io/flowcore-pathways/commit/c0aa8512a9c78e562d3cd78fe3bb7be6c5566a0c))

## [0.19.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.18.0...v0.19.0) (2026-03-24)

### Features

- add cluster-aware pump reset functionality ([#51](https://github.com/flowcore-io/flowcore-pathways/issues/51))
  ([03f110b](https://github.com/flowcore-io/flowcore-pathways/commit/03f110b2a3e63f1ce12b05993e3da042cb2a7199))

## [0.18.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.17.5...v0.18.0) (2026-03-23)

### Features

- add Node.js/Bun cluster transport with runtime auto-detection
  ([#49](https://github.com/flowcore-io/flowcore-pathways/issues/49))
  ([31ebc99](https://github.com/flowcore-io/flowcore-pathways/commit/31ebc9992ad41f9447258dc6af550881b0da34be))

## [0.17.5](https://github.com/flowcore-io/flowcore-pathways/compare/v0.17.4...v0.17.5) (2026-03-21)

### Bug Fixes

- auto-start pump when instance becomes cluster leader
  ([#47](https://github.com/flowcore-io/flowcore-pathways/issues/47))
  ([fe74d59](https://github.com/flowcore-io/flowcore-pathways/commit/fe74d592ddd97dcacae79a3e017575a0e980c269))

## [0.17.4](https://github.com/flowcore-io/flowcore-pathways/compare/v0.17.3...v0.17.4) (2026-03-21)

### Bug Fixes

- register cluster instances with full ws:// URL including port
  ([#45](https://github.com/flowcore-io/flowcore-pathways/issues/45))
  ([0cb1493](https://github.com/flowcore-io/flowcore-pathways/commit/0cb1493618bb4ed5c049336c23e9bf28c3b2079d))

## [0.17.3](https://github.com/flowcore-io/flowcore-pathways/compare/v0.17.2...v0.17.3) (2026-03-20)

### Bug Fixes

- suppress PostgreSQL NOTICE messages from CREATE TABLE IF NOT EXISTS
  ([#43](https://github.com/flowcore-io/flowcore-pathways/issues/43))
  ([3def1d9](https://github.com/flowcore-io/flowcore-pathways/commit/3def1d9c6e9711f529010d77eaedd0b17f2799f0))

## [0.17.2](https://github.com/flowcore-io/flowcore-pathways/compare/v0.17.1...v0.17.2) (2026-03-20)

### Bug Fixes

- use lightweight TenantTranslateNameToIdCommand instead of TenantFetchCommand
  ([466b040](https://github.com/flowcore-io/flowcore-pathways/commit/466b0400290644e9fb5c870c2fef04ec177f9719))

## [0.17.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.17.0...v0.17.1) (2026-03-19)

### Bug Fixes

- migrate npm publish to blacksmith trusted auth (no classic tokens)
  ([04764d7](https://github.com/flowcore-io/flowcore-pathways/commit/04764d7a6f6e216324ce65edd2ba0cc6a097f22f))

## [0.17.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.16.4...v0.17.0) (2026-03-19)

### Features

- add cluster mode and data pump integration
  ([231384a](https://github.com/flowcore-io/flowcore-pathways/commit/231384a8685993040c1d2b637822499f9f756000))
- add cluster mode and data pump integration
  ([9ca0fcb](https://github.com/flowcore-io/flowcore-pathways/commit/9ca0fcb10a9e7c8a6f266dc2c568e30a0b4e9672))
- add declarative registration and auto-provisioning
  ([ee7f36a](https://github.com/flowcore-io/flowcore-pathways/commit/ee7f36ae87fb3fd901b9a9f918ffc82b19008939))

### Bug Fixes

- replace inline npm: specifiers with import map references
  ([470732f](https://github.com/flowcore-io/flowcore-pathways/commit/470732fac377ed5d3f54d3ef852d792dbb58cef6))
- resolve lint errors in cluster manager
  ([a809b6a](https://github.com/flowcore-io/flowcore-pathways/commit/a809b6a1daee16b276ffdb9c88a9f31233592275))
- resolve pre-existing Buffer/BlobPart type error in file pathway write
  ([ba08aa3](https://github.com/flowcore-io/flowcore-pathways/commit/ba08aa334eb51c86894c6a39ee2010c22fc16dc5))
- use runtime transport abstraction for cross-platform npm build
  ([9e4f7b9](https://github.com/flowcore-io/flowcore-pathways/commit/9e4f7b90ce45f1f8bfae913aeeb970971fad5dea))

## [0.16.4](https://github.com/flowcore-io/flowcore-pathways/compare/v0.16.3...v0.16.4) (2025-07-25)

### Bug Fixes

- add logging on send fail
  ([3c0da76](https://github.com/flowcore-io/flowcore-pathways/commit/3c0da76353da03e110102250c466dde7cd3cd48c))

## [0.16.3](https://github.com/flowcore-io/flowcore-pathways/compare/v0.16.2...v0.16.3) (2025-06-20)

### Bug Fixes

- enhance error logging and validation feedback in PathwaysBuilder
  ([7346aba](https://github.com/flowcore-io/flowcore-pathways/commit/7346ababec419f46f6102408e41ce2580b41dcdf))

## [0.16.2](https://github.com/flowcore-io/flowcore-pathways/compare/v0.16.1...v0.16.2) (2025-06-12)

### Bug Fixes

- allow userIdResolver to be regular return also
  ([8420480](https://github.com/flowcore-io/flowcore-pathways/commit/84204800a8c6e7d27ca6c4bac3f95019159d301a))
- change metadata
  ([18dcbbd](https://github.com/flowcore-io/flowcore-pathways/commit/18dcbbd3573ec7c7b52fd6af20896a3730a1a388))
- change metadata
  ([a7a9bfa](https://github.com/flowcore-io/flowcore-pathways/commit/a7a9bfa5f98b2021660d99b7d864283b5cbca615))
- fix some tests
  ([705870c](https://github.com/flowcore-io/flowcore-pathways/commit/705870c7fd8d220b33be71a6e4aaddd50afcb9fe))
- make zod a peer dependency in npm package
  ([930033e](https://github.com/flowcore-io/flowcore-pathways/commit/930033e3d586a61ee0099a55ddb6ee5f48565c5a))
- make zod a peer dependency in npm package
  ([de3b93f](https://github.com/flowcore-io/flowcore-pathways/commit/de3b93fe8882199159d9090ba5f81f8b47e1a424))

## [0.16.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.16.0...v0.16.1) (2025-06-04)

### Bug Fixes

- **session-pathway:** :art: update write method to accept structured input
  ([86e54a7](https://github.com/flowcore-io/flowcore-pathways/commit/86e54a79cb8bef32677f308eb51a50eef6d1f071))

## [0.16.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.15.3...v0.16.0) (2025-06-03)

### Features

- **postgres:** :sparkles: add connection pool configuration options for PostgreSQL
  ([9ba9966](https://github.com/flowcore-io/flowcore-pathways/commit/9ba9966706c13bba441ef8538a0ecfe405191307))

### Bug Fixes

- **postgres:** :art: clean up whitespace in postgres-adapter.ts
  ([d16e0a9](https://github.com/flowcore-io/flowcore-pathways/commit/d16e0a9dfc0b02e533143dfcc5fe34e57bf22cea))
- **postgres:** :art: update PostgresJsOptions interface for better type safety
  ([0fee92e](https://github.com/flowcore-io/flowcore-pathways/commit/0fee92eaad3ceb9a387cb6cee9d3029a254b8c15))

## [0.15.3](https://github.com/flowcore-io/flowcore-pathways/compare/v0.15.2...v0.15.3) (2025-06-03)

### Bug Fixes

- add debug
  ([c5b0776](https://github.com/flowcore-io/flowcore-pathways/commit/c5b0776af5edfb64a568e497e31ed5181c59bb2d))

## [0.15.2](https://github.com/flowcore-io/flowcore-pathways/compare/v0.15.1...v0.15.2) (2025-06-03)

### Bug Fixes

- update transformer core
  ([1b621ef](https://github.com/flowcore-io/flowcore-pathways/commit/1b621ef076016d6ef0cf378a883a113df6c022c0))

## [0.15.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.15.0...v0.15.1) (2025-05-28)

### Bug Fixes

- export file types
  ([203cc73](https://github.com/flowcore-io/flowcore-pathways/commit/203cc735aaedcf9bf44f045fd8a15916917b7ac1))

## [0.15.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.14.0...v0.15.0) (2025-05-27)

### Features

- file writer + changes to write and writeBatch args
  ([5cbbb8f](https://github.com/flowcore-io/flowcore-pathways/commit/5cbbb8f83c5b8cdba11436565c4d36c1ad3faa61))
- unified write method
  ([19f00bd](https://github.com/flowcore-io/flowcore-pathways/commit/19f00bd550d5b167e0104d9c8ef5a2751a909041))

### Bug Fixes

- fix session pathway
  ([5b8b1a0](https://github.com/flowcore-io/flowcore-pathways/commit/5b8b1a0b846f97adb679ce79ddd61bdc8868caf9))
- fix types
  ([2235058](https://github.com/flowcore-io/flowcore-pathways/commit/22350588845db0a1e320d80928653210048b9a29))
- update readme
  ([2285c96](https://github.com/flowcore-io/flowcore-pathways/commit/2285c960d9f3d95c09092c91ab8b93b4fc98a94f))
- update tests and readme
  ([c3af713](https://github.com/flowcore-io/flowcore-pathways/commit/c3af7133196bb5da5cf7f342c2922bb7ad778fe9))

## [0.14.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.13.2...v0.14.0) (2025-05-23)

### Features

- switch from typebox to zod
  ([e20e8f8](https://github.com/flowcore-io/flowcore-pathways/commit/e20e8f81a9cf68eaa598be5d43ef34f346f136ea))

### Bug Fixes

- fix tests
  ([05496b9](https://github.com/flowcore-io/flowcore-pathways/commit/05496b993669449d8bfe758e2647d4f2a2dbbf06))
- set defaults on write and process
  ([c01ac59](https://github.com/flowcore-io/flowcore-pathways/commit/c01ac59cd4097d832c009e90e7259644e84a9612))

## [0.13.2](https://github.com/flowcore-io/flowcore-pathways/compare/v0.13.1...v0.13.2) (2025-05-14)

### Performance Improvements

- ability to adjust the log level of internal logs
  ([eaeb9c5](https://github.com/flowcore-io/flowcore-pathways/commit/eaeb9c58a53be3effb6ba54621535a531b11e82e))

## [0.13.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.13.0...v0.13.1) (2025-04-22)

### Bug Fixes

- **pathways:** :art: extract audit constants for better readability
  ([9a349b8](https://github.com/flowcore-io/flowcore-pathways/commit/9a349b865e8bc5627a50a4b132d368fcba4bf986))

## [0.13.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.12.0...v0.13.0) (2025-04-22)

### Features

- **session-pathways:** :sparkles: added support for api keys in session pathways
  ([0ada03e](https://github.com/flowcore-io/flowcore-pathways/commit/0ada03e10e0a8c837e23f0246ec2e1250ac56fd7))

## [0.12.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.11.0...v0.12.0) (2025-04-15)

### Features

- **pathways:** :sparkles: add SessionUserResolver for session-specific user resolvers
  ([87be987](https://github.com/flowcore-io/flowcore-pathways/commit/87be987825e6c1b465950644d8a3b9d6ed170a7d))

### Bug Fixes

- :rotating_light: fixed linting errors
  ([a4ed698](https://github.com/flowcore-io/flowcore-pathways/commit/a4ed69892ff604e8ef57e9eafae411c61ad235bb))
- **pathways:** :art: update SessionUser store to support unknown timeout types
  ([7330cbf](https://github.com/flowcore-io/flowcore-pathways/commit/7330cbfef35001bbb91b2072e6a35345549c7383))
- **pathways:** :bug: update session user resolvers to use enableSessionUserResolvers flag
  ([13623de](https://github.com/flowcore-io/flowcore-pathways/commit/13623de687db252c9ba89499d5ce3171783014ef))

## [0.11.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.10.0...v0.11.0) (2025-04-14)

### Features

- batch support
  ([32b641e](https://github.com/flowcore-io/flowcore-pathways/commit/32b641e4f181d9ff747a1f0b2bab85a9aea48504))
- batch support
  ([4ccf19b](https://github.com/flowcore-io/flowcore-pathways/commit/4ccf19b73419589ddea56dfa13533c4e73947287))

## [0.10.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.9.1...v0.10.0) (2025-04-09)

### Features

- allow to chain handle, subscribe, onError and onAnyError
  ([a560142](https://github.com/flowcore-io/flowcore-pathways/commit/a560142b940c61626a69d41b6c64dcad7947c957))
- allow to chain handle, subscribe, onError and onAnyError
  ([4ac4fdb](https://github.com/flowcore-io/flowcore-pathways/commit/4ac4fdb245ede9ef6c7bcf7e79918a9744bec611))

### Bug Fixes

- only create table if it doesn't exist
  ([828d584](https://github.com/flowcore-io/flowcore-pathways/commit/828d58499067d6a46fa6e293b0c4eac67be840c7))

## [0.9.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.9.0...v0.9.1) (2025-04-08)

### Bug Fixes

- force bun-sqlite-key-value only as optional dependency
  ([c8a4ce5](https://github.com/flowcore-io/flowcore-pathways/commit/c8a4ce523def84e33c8986da04b758ab0b45ac17))

## [0.9.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.8.0...v0.9.0) (2025-03-18)

### Features

- **pathways:** :sparkles: Introduce Session Pathways for session management
  ([5ad1f1d](https://github.com/flowcore-io/flowcore-pathways/commit/5ad1f1d706dcfb4ba517c38a2748274d43762cb6))

### Bug Fixes

- **pathways:** :art: Change import of KvAdapter to type import
  ([732da2d](https://github.com/flowcore-io/flowcore-pathways/commit/732da2d191b87781b2be3adf9efa150e2eaab3ef))

## [0.8.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.7.0...v0.8.0) (2025-03-18)

### Features

- **pathways:** :sparkles: Add session-specific user resolver functionality
  ([0e0c074](https://github.com/flowcore-io/flowcore-pathways/commit/0e0c074b451b15d3a83ea49f0d838ed559306290))

## [0.7.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.6.0...v0.7.0) (2025-03-18)

### Features

- **pathways:** :sparkles: Add cloning functionality to PathwaysBuilder
  ([674c72a](https://github.com/flowcore-io/flowcore-pathways/commit/674c72a085c9e8805d127ebd2ae70c0279d990e4))

## [0.6.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.5.0...v0.6.0) (2025-03-18)

### Features

- **pathways:** :sparkles: Add auditMode option to PathwayWriteOptions
  ([f2db7f3](https://github.com/flowcore-io/flowcore-pathways/commit/f2db7f34382ccb618c24d54af74294b3d005dca3))
- **pathways:** :sparkles: Add user ID resolver configuration to PathwaysBuilder
  ([9faef35](https://github.com/flowcore-io/flowcore-pathways/commit/9faef35a76764b9419938ac8d372fbbaa4438a23))

### Bug Fixes

- **pathways:** :art: Refactor audit handler to use user resolver method
  ([a63e673](https://github.com/flowcore-io/flowcore-pathways/commit/a63e673fb3c0718ce9eb1f3491b41d800d85dee3))

## [0.5.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.4.0...v0.5.0) (2025-03-17)

### Features

- **pathways:** :sparkles: Add event payload validation and improve handler typings
  ([228e262](https://github.com/flowcore-io/flowcore-pathways/commit/228e262527a9e1d26aaa68f959480b3a3d2ef70e))

## [0.4.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.3.0...v0.4.0) (2025-03-15)

### Features

- **postgres:** :sparkles: Add support for connection string and individual parameters in PostgreSQL configuration
  ([881fba2](https://github.com/flowcore-io/flowcore-pathways/commit/881fba26485349a3d4253cdb112928b9a9c31996))

## [0.3.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.2.4...v0.3.0) (2025-03-15)

### Features

- **postgres:** :sparkles: Enhance PostgreSQL configuration with connection string support
  ([9b51155](https://github.com/flowcore-io/flowcore-pathways/commit/9b51155eaa8f11c5ca3e8f6422d2b4268c4f27ea))

## [0.2.4](https://github.com/flowcore-io/flowcore-pathways/compare/v0.2.3...v0.2.4) (2025-03-15)

### Bug Fixes

- **logger:** :art: Update error method signatures and improve JSDoc documentation
  ([07ab772](https://github.com/flowcore-io/flowcore-pathways/commit/07ab77237c7aa88f6bc5999ff95148873c2e45d0))

## [0.2.3](https://github.com/flowcore-io/flowcore-pathways/compare/v0.2.2...v0.2.3) (2025-03-15)

### Bug Fixes

- **dependencies:** :art: Update deno.lock with new package versions and metadata
  ([62d85f5](https://github.com/flowcore-io/flowcore-pathways/commit/62d85f56a05c49fdc43c66781901197868e0dc29))

## [0.2.2](https://github.com/flowcore-io/flowcore-pathways/compare/v0.2.1...v0.2.2) (2025-03-15)

### Bug Fixes

- **deno.json:** :memo: Update library description to specify TypeScript
  ([014f1fc](https://github.com/flowcore-io/flowcore-pathways/commit/014f1fc88d5e5545dd92ff78fa0aae86a9aceebb))
- **mod:** :memo: Add module declaration comments to pathways and mod files
  ([275f41a](https://github.com/flowcore-io/flowcore-pathways/commit/275f41ac9d75b2f2509ddf78ddbd31fc8cd3914a))
- **types:** :memo: Add module declaration comments and improve JSDoc formatting
  ([21781f2](https://github.com/flowcore-io/flowcore-pathways/commit/21781f2ab8b8064935d831dfc9f2965f703af343))

## [0.2.1](https://github.com/flowcore-io/flowcore-pathways/compare/v0.2.0...v0.2.1) (2025-03-15)

### Bug Fixes

- **dependencies:** :art: Update package versions in deno.lock and import statements
  ([e47298e](https://github.com/flowcore-io/flowcore-pathways/commit/e47298e565743ebc7381d7d9683ddc7f33b98bf0))

## [0.2.0](https://github.com/flowcore-io/flowcore-pathways/compare/v0.1.0...v0.2.0) (2025-03-15)

### Features

- :sparkles: Add support for file-based pathways and multi-event writes
  ([e9d9bcc](https://github.com/flowcore-io/flowcore-pathways/commit/e9d9bcc8d4f6ff8959f99760c736671ba422e4a5))
- :sparkles: Allow non-async pathway handlers in PathwaysBuilder
  ([4313e63](https://github.com/flowcore-io/flowcore-pathways/commit/4313e635c04a6bd9a395f9df782482a0c18d0f37))
- :sparkles: Enhance PathwaysBuilder with improved type safety and writable pathway support
  ([a2c1c36](https://github.com/flowcore-io/flowcore-pathways/commit/a2c1c36aa5537be2aeec9b8e7bb744ed9a1243a8))
- :sparkles: Initialize core Flowcore Pathways library with essential components
  ([dfa32f1](https://github.com/flowcore-io/flowcore-pathways/commit/dfa32f1601b1c6851d87fb749fd9688b13fe398e))
- Add pathway state management with key-value storage support
  ([c717a2e](https://github.com/flowcore-io/flowcore-pathways/commit/c717a2e3757445cfb52b580c0ca67c746a16a622))
- **pathways:** :sparkles: Add audit functionality to PathwaysBuilder
  ([bdc68fe](https://github.com/flowcore-io/flowcore-pathways/commit/bdc68fe36d49c8b1827d63ee686f15afd76769bb))
- **pathways:** :sparkles: Implement error handling and retry mechanism in PathwaysBuilder
  ([5300036](https://github.com/flowcore-io/flowcore-pathways/commit/5300036370ce573a06dac65fc5b0fdf1ee9f3ffd))
- **pathways:** :sparkles: Introduce logging functionality in PathwaysBuilder
  ([9cef56a](https://github.com/flowcore-io/flowcore-pathways/commit/9cef56a8111336d2cfd26e72edbc01784cc0ef1a))
- **postgres:** :sparkles: Integrate PostgreSQL support for pathway state management
  ([710ab3f](https://github.com/flowcore-io/flowcore-pathways/commit/710ab3f24e4865f5259f773a73cbae12fe3f8795))
- **router:** :sparkles: Add secret key validation for PathwayRouter
  ([3a6a70a](https://github.com/flowcore-io/flowcore-pathways/commit/3a6a70a194ac8589ea6cc56cae741f2902befcf0))
- **tests:** :sparkles: Add comprehensive tests for pathways and router functionality
  ([ae032fd](https://github.com/flowcore-io/flowcore-pathways/commit/ae032fdec6c2f9c58c95dd1153c951d0d9915b2c))

### Bug Fixes

- **deno.json:** :art: Update test commands to remove unstable flag
  ([7fb6dd2](https://github.com/flowcore-io/flowcore-pathways/commit/7fb6dd22e4cf7f778725fb53a84b0f3ab222fa0a))
- **deno.lock:** :wrench: Fixed the npm building by updating the imports to be consisten
  ([5700b20](https://github.com/flowcore-io/flowcore-pathways/commit/5700b20ee2b93dca88ce3d4cc3d826ffe6db2cc4))
- **readme:** :fire: Remove Example Projects section from README
  ([bd27270](https://github.com/flowcore-io/flowcore-pathways/commit/bd27270ae0f80c46074def5ef3a08410677ebb68))
- **readme:** :memo: Update library description and installation instructions in README
  ([cbd3d33](https://github.com/flowcore-io/flowcore-pathways/commit/cbd3d330a8e6809c9cbb1bc8582598d3cd1992d5))
- **readme:** :memo: Update README with detailed usage examples and core concepts
  ([5e26e9b](https://github.com/flowcore-io/flowcore-pathways/commit/5e26e9b8f2b06c56e0c65dbce09d6c7e2fe36edd))
- **router:** :bug: Improve error handling in PathwayRouter processing
  ([56a00eb](https://github.com/flowcore-io/flowcore-pathways/commit/56a00eb9c9d8b056b40398eb40c213fd876e4226))
- **router:** :bug: Update processEvent method to include return type
  ([af5b821](https://github.com/flowcore-io/flowcore-pathways/commit/af5b821187404d72c1566f2ebdb9c7fbcbb0bb3b))
