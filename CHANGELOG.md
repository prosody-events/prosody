# Changelog

## [0.11.0](https://github.com/prosody-events/prosody/compare/prosody-v0.10.0...prosody-v0.11.0) (2026-12-30)


### Features

* publish Kafka records after keyed state commits ([#250](https://github.com/prosody-events/prosody/issues/250)) ([4614acb](https://github.com/prosody-events/prosody/commit/4614acb27c801f3422b283d0c7270a9ea986e197))


### Bug Fixes

* commit past transaction markers at partition EOF ([#261](https://github.com/prosody-events/prosody/issues/261)) ([8f9c802](https://github.com/prosody-events/prosody/commit/8f9c80262acf880d0991bbadb50ac39d62a7308c))
* **consumer:** release loader permits after deferred retries ([#251](https://github.com/prosody-events/prosody/issues/251)) ([df4a8a1](https://github.com/prosody-events/prosody/commit/df4a8a1d06f4221247a82ab6bf473b81aa51d70d))
* **defer:** delay failed retries and show deferred timers to hooks ([#265](https://github.com/prosody-events/prosody/issues/265)) ([6c83b49](https://github.com/prosody-events/prosody/commit/6c83b490a173400fa86094e2d29b56ddcd51b18c))
* **defer:** keep a deferred timer until its retry commits ([#263](https://github.com/prosody-events/prosody/issues/263)) ([45b4649](https://github.com/prosody-events/prosody/commit/45b464936e0056850752a237e00248afbdd8db51))
* keep a deferred timer that reschedules itself ([#248](https://github.com/prosody-events/prosody/issues/248)) ([12a3441](https://github.com/prosody-events/prosody/commit/12a34411e531fa7af99ab8dad8634f137be39b37))
* log one calm warning when a rebalance or shutdown drops work ([#259](https://github.com/prosody-events/prosody/issues/259)) ([28be48f](https://github.com/prosody-events/prosody/commit/28be48fc6c769918a9603a3798e07c7c28181744))
* pass Clippy 1.101 without moving the batch flush onto the stack ([#252](https://github.com/prosody-events/prosody/issues/252)) ([cfdff02](https://github.com/prosody-events/prosody/commit/cfdff0223d4a276a234a88bb57ba8a80c98a8853))
* recover a partition and end a process after a stalled transaction ([#255](https://github.com/prosody-events/prosody/issues/255)) ([18d90b1](https://github.com/prosody-events/prosody/commit/18d90b1c21ded09c96559c5f24c550f28811e630))
* resume partition processing after a transactional send failure ([#253](https://github.com/prosody-events/prosody/issues/253)) ([bb40659](https://github.com/prosody-events/prosody/commit/bb406595e38b1f29e37b0562c048b47766f5f5ce))
* run an event again when its restored state was promoted late ([#257](https://github.com/prosody-events/prosody/issues/257)) ([61bb6ac](https://github.com/prosody-events/prosody/commit/61bb6ac43f33db6b699b0a24a4319bb5f2bb9a17))
* **timers:** clear the rows that a failed timer call left ([#270](https://github.com/prosody-events/prosody/issues/270)) ([a2de35a](https://github.com/prosody-events/prosody/commit/a2de35a57a40979d38a3f3215be524c5bcf6b68c))
* **timers:** keep a firing timer until its event commits ([#264](https://github.com/prosody-events/prosody/issues/264)) ([adc8dc7](https://github.com/prosody-events/prosody/commit/adc8dc7759bdbd037647afe9ecff0e9d7179aba8))
* **timers:** read the timer state again after a failed write ([#272](https://github.com/prosody-events/prosody/issues/272)) ([4dad5e2](https://github.com/prosody-events/prosody/commit/4dad5e2d5e8f731c7185d46e2d2da683979a13f3))


### Performance Improvements

* **consumer:** choose the partition assignor from the topic count ([#160](https://github.com/prosody-events/prosody/issues/160)) ([e9fafb9](https://github.com/prosody-events/prosody/commit/e9fafb966cd5f475b7493ba90e7a5a172fff0857))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * prosody-macros bumped from 0.10.0 to 0.11.0

## [0.10.0](https://github.com/prosody-events/prosody/compare/prosody-v0.9.0...prosody-v0.10.0) (2026-12-15)


### Features

* **consumer:** process a backlog of one key as a run, and add batch objects ([#154](https://github.com/prosody-events/prosody/issues/154)) ([18887a5](https://github.com/prosody-events/prosody/commit/18887a54aa1acefd7d51c4168bd71c753cdd8849))
* **consumer:** settle the earlier calls of a run when a later call fails ([#158](https://github.com/prosody-events/prosody/issues/158)) ([e83d125](https://github.com/prosody-events/prosody/commit/e83d1258e6716ee27431d1ac758ef7b20666304d))
* keep Kafka broker connections alive ([#147](https://github.com/prosody-events/prosody/issues/147)) ([9186361](https://github.com/prosody-events/prosody/commit/918636135e8a9b78671e960303d58b321c6830f4))
* **loader:** read deferred and stateful messages through memory, Cassandra, and Kafka tiers ([#151](https://github.com/prosody-events/prosody/issues/151)) ([31104d3](https://github.com/prosody-events/prosody/commit/31104d331830a87c7db55b5187111b2fe2bbf542))
* **state_reader:** build Cassandra readers without a Kafka loader ([#149](https://github.com/prosody-events/prosody/issues/149)) ([508d382](https://github.com/prosody-events/prosody/commit/508d382f577350cd0870bc8dcd53c95c5cb96e2c))
* **state:** make the memtable size a budget for all partitions ([#145](https://github.com/prosody-events/prosody/issues/145)) ([4a80b3f](https://github.com/prosody-events/prosody/commit/4a80b3f3c52badec46ee22611a830da1cd627f5e))


### Bug Fixes

* **config:** reject degenerate settings at startup and share the defer store cache ([#157](https://github.com/prosody-events/prosody/issues/157)) ([eaf316a](https://github.com/prosody-events/prosody/commit/eaf316a81e8a8f797f4677c8d8a1742b21bb6281))
* **consumer:** mark the defer outputs and errors non-exhaustive ([#156](https://github.com/prosody-events/prosody/issues/156)) ([e4e48e7](https://github.com/prosody-events/prosody/commit/e4e48e77f4c80d015b07d7f9242724a56049f3bb))
* **deps:** update dependencies to their latest versions ([#155](https://github.com/prosody-events/prosody/issues/155)) ([e38bb5a](https://github.com/prosody-events/prosody/commit/e38bb5a3c1d83e2171da5c3d2e726264034baf69))
* **loader:** run the Kafka loader on a plain thread that ends with its last handle ([#148](https://github.com/prosody-events/prosody/issues/148)) ([5c863ac](https://github.com/prosody-events/prosody/commit/5c863ac5fe02f0c299cd0769aa65f07c9712aea9))
* **peer:** recover from a held or unspecified peer bind address ([#141](https://github.com/prosody-events/prosody/issues/141)) ([bd5c4ca](https://github.com/prosody-events/prosody/commit/bd5c4caeaff3273c7b604f820cdfb780147dcaa9))
* **state:** use only async scc calls in the in-memory cell store ([#146](https://github.com/prosody-events/prosody/issues/146)) ([05798c8](https://github.com/prosody-events/prosody/commit/05798c868e8b49334e086a1e76005ead179bbd34))
* **test:** delete the shared fjall test database when the process ends ([#153](https://github.com/prosody-events/prosody/issues/153)) ([cf51293](https://github.com/prosody-events/prosody/commit/cf51293a688a13aa2176816774857cfed91eee62))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * prosody-macros bumped from 0.9.0 to 0.10.0

## [0.9.0](https://github.com/prosody-events/prosody/compare/prosody-v0.8.0...prosody-v0.9.0) (2026-11-17)


### Features

* add a Kafka rack for fetches from the closest replica ([#137](https://github.com/prosody-events/prosody/issues/137)) ([bc9e7de](https://github.com/prosody-events/prosody/commit/bc9e7de9c256beb317da93890453d318b7a0e6d7))


### Bug Fixes

* close idle Kafka connections before the network drops them ([#140](https://github.com/prosody-events/prosody/issues/140)) ([3794fe9](https://github.com/prosody-events/prosody/commit/3794fe973e6c909fa80d63648360c47a8c5fb2bf))
* **state:** publish routing rows only for topics that write state ([#139](https://github.com/prosody-events/prosody/issues/139)) ([015e04c](https://github.com/prosody-events/prosody/commit/015e04c2748ad3fe04ec6f7140eea86b62c0cd51))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * prosody-macros bumped from 0.8.0 to 0.9.0

## [0.8.0](https://github.com/prosody-events/prosody/compare/prosody-v0.7.1...prosody-v0.8.0) (2026-11-11)


### Features

* **state:** add a presence check to value collections ([#104](https://github.com/prosody-events/prosody/issues/104)) ([7aed98c](https://github.com/prosody-events/prosody/commit/7aed98cb16d6618a4afb14a62dd34081ad5f2f24))
* use the broker-side consumer group protocol (KIP-848) ([#127](https://github.com/prosody-events/prosody/issues/127)) ([962cd52](https://github.com/prosody-events/prosody/commit/962cd52468aeed3232fae4a81b96f3f202eb15a9))


### Bug Fixes

* alert operators on failures that do not heal ([#120](https://github.com/prosody-events/prosody/issues/120)) ([29ba48a](https://github.com/prosody-events/prosody/commit/29ba48ae78eec40b4b6edda9cb42ba8cda06162b))
* close the TESTING.md edit gate on partial reads and missing jq ([#124](https://github.com/prosody-events/prosody/issues/124)) ([69db8f7](https://github.com/prosody-events/prosody/commit/69db8f7cdaa4d3c3502f33a5297dbbcd4db47dc3))
* **consumer:** add a fetch wait setting ([#126](https://github.com/prosody-events/prosody/issues/126)) ([bf93a5f](https://github.com/prosody-events/prosody/commit/bf93a5f46f5b950c4a53995993a3bf735a8ad4f1))
* **deps:** upgrade dependencies ([#129](https://github.com/prosody-events/prosody/issues/129)) ([7c96010](https://github.com/prosody-events/prosody/commit/7c960101222b8bcbb487b5128e83e7c344f9582b))
* log expected, retried failures at warn ([#118](https://github.com/prosody-events/prosody/issues/118)) ([1e1813a](https://github.com/prosody-events/prosody/commit/1e1813ae98bfdc2ab96565d3b1eb1ed8a457d774))
* shut the handler down when a revoke ends a partition during startup ([#130](https://github.com/prosody-events/prosody/issues/130)) ([477a61e](https://github.com/prosody-events/prosody/commit/477a61e897d9c8edb3c68b1cf06d352cbfe3d81a))
* stop timer key-index reads from scanning fired-timer tombstones ([#115](https://github.com/prosody-events/prosody/issues/115)) ([2e7d3ca](https://github.com/prosody-events/prosody/commit/2e7d3cad9689a9286105baf83a75516aa187f06a))
* **timers:** convert slab watermark on slab-size migration and read segment statics once ([#111](https://github.com/prosody-events/prosody/issues/111)) ([9353b48](https://github.com/prosody-events/prosody/commit/9353b4859ab72fc3e24e4b6780933fefc292bebf))
* **timers:** give the scheduler actor sole ownership of timer memory ([#119](https://github.com/prosody-events/prosody/issues/119)) ([c6282a6](https://github.com/prosody-events/prosody/commit/c6282a6757ed45c9a53fadb4c6acc7bd0c8ba1d1))


### Performance Improvements

* read each partition from its own librdkafka queue ([#114](https://github.com/prosody-events/prosody/issues/114)) ([98e39f0](https://github.com/prosody-events/prosody/commit/98e39f07144f87f4d642acfb70254edb4b4255af))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * prosody-macros bumped from 0.7.1 to 0.8.0

## [0.7.1](https://github.com/prosody-events/prosody/compare/prosody-v0.7.0...prosody-v0.7.1) (2026-10-13)


### Bug Fixes

* resolve Rust 1.99 Clippy failures in tests ([#106](https://github.com/prosody-events/prosody/issues/106)) ([aee0a32](https://github.com/prosody-events/prosody/commit/aee0a328be50b934a6c4302ba96fa0b50991bd13))
* stop stalling partitions at empty segment tails ([#113](https://github.com/prosody-events/prosody/issues/113)) ([6fb0141](https://github.com/prosody-events/prosody/commit/6fb014111e7e864a57559fa47b1aad146d54d025))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * prosody-macros bumped from 0.7.0 to 0.7.1

## [0.7.0](https://github.com/prosody-events/prosody/compare/prosody-v0.6.0...prosody-v0.7.0) (2026-09-29)


### Features

* accept borrowed collection keys ([#79](https://github.com/prosody-events/prosody/issues/79)) ([420fa26](https://github.com/prosody-events/prosody/commit/420fa26502f4d6dc84e21c1a88593f0c44c45a36))
* add a presence-only set collection ([#75](https://github.com/prosody-events/prosody/issues/75)) ([3bfdc3e](https://github.com/prosody-events/prosody/commit/3bfdc3e6e07a8cab07af7d8b9fa1384837b64aee))
* add bounded map and deque queries ([#74](https://github.com/prosody-events/prosody/issues/74)) ([82fe206](https://github.com/prosody-events/prosody/commit/82fe2066c2bd9c35898b719f11e61a2f0263abf8))
* add fluent map queries with limit push-down ([#72](https://github.com/prosody-events/prosody/issues/72)) ([38f9b4d](https://github.com/prosody-events/prosody/commit/38f9b4d6eeaf70686daf18bb6a0e25f7e2fa25a6))
* add keyed-state cell metrics ([#82](https://github.com/prosody-events/prosody/issues/82)) ([9a499b9](https://github.com/prosody-events/prosody/commit/9a499b95d5e675dd05db4e18e936d9e7c341cf3b))
* add presence-only key reads and map is_empty ([#71](https://github.com/prosody-events/prosody/issues/71)) ([a93ae12](https://github.com/prosody-events/prosody/commit/a93ae1274794a4d1d49948a8a8995f08b874501d))
* carry the retry ordinal on DemandType ([#91](https://github.com/prosody-events/prosody/issues/91)) ([3da0adf](https://github.com/prosody-events/prosody/commit/3da0adfd4e707b1184384a2f3f41463ba3653ac0))
* **state:** anchor the commit point on collection evidence ([#90](https://github.com/prosody-events/prosody/issues/90)) ([ea69964](https://github.com/prosody-events/prosody/commit/ea699645641da40a2851b31595887456264db9c3))
* **state:** share fluent collection queries across read APIs ([#95](https://github.com/prosody-events/prosody/issues/95)) ([80887f8](https://github.com/prosody-events/prosody/commit/80887f8d69ff4f6862a3ba23241a60da618a8734))


### Bug Fixes

* allow published reads without topic subscriptions ([#81](https://github.com/prosody-events/prosody/issues/81)) ([87ea311](https://github.com/prosody-events/prosody/commit/87ea311049cd9c18b581e4db75509ecfb578f7db))
* **deps:** upgrade dependencies ([#99](https://github.com/prosody-events/prosody/issues/99)) ([8a91e60](https://github.com/prosody-events/prosody/commit/8a91e600bd9e59b5eeda9dc45a7814562e730d0f))
* resolve all Rust 1.98 quality issues ([#83](https://github.com/prosody-events/prosody/issues/83)) ([fc48b63](https://github.com/prosody-events/prosody/commit/fc48b633cf76466c136ab12f5ab9db978abecfbc))
* serialize keyed-state publication ([#77](https://github.com/prosody-events/prosody/issues/77)) ([c759797](https://github.com/prosody-events/prosody/commit/c7597978ed050d13c4f2085e9db15d6e2bc8e0b2))
* **state:** create and delete fjall keyspaces off the rebalance path ([#102](https://github.com/prosody-events/prosody/issues/102)) ([0e379da](https://github.com/prosody-events/prosody/commit/0e379daa55621f0667e3e54909f8511fd0ed8e49))
* **state:** read routing partition counts once from broker metadata ([#103](https://github.com/prosody-events/prosody/issues/103)) ([914ccf1](https://github.com/prosody-events/prosody/commit/914ccf135786530bdf7166cb874283aba13d3650))
* **tracing:** quiet OpenTelemetry info logs by default ([#100](https://github.com/prosody-events/prosody/issues/100)) ([0c800a5](https://github.com/prosody-events/prosody/commit/0c800a521ad2efe8a9de3aaefdad68d7230c3aa2))
* write the retry timer before every deferred queue write ([#93](https://github.com/prosody-events/prosody/issues/93)) ([5b0aecf](https://github.com/prosody-events/prosody/commit/5b0aecf6ad18e90c0cc8fb981873cac43b7fc6ca))


### Performance Improvements

* **state:** cut allocations in keyed-state batch reads ([#98](https://github.com/prosody-events/prosody/issues/98)) ([7bb6f78](https://github.com/prosody-events/prosody/commit/7bb6f780208ab95bb294fb1bb5e11ad637336aa1))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * prosody-macros bumped from 0.6.0 to 0.7.0

## [0.6.0](https://github.com/prosody-events/prosody/compare/prosody-v0.5.0...prosody-v0.6.0) (2026-08-19)


### Features

* add binary JSON codec bundle ([#61](https://github.com/prosody-events/prosody/issues/61)) ([05f5a0d](https://github.com/prosody-events/prosody/commit/05f5a0dacc9729bcc07d8c2b5c757444e51912bb))
* add excise records ([#60](https://github.com/prosody-events/prosody/issues/60)) ([a349033](https://github.com/prosody-events/prosody/commit/a3490334293e0ab337adddb3bdf7ec89b9fd59a6))
* **peer:** peer delivery and synchrony recovery ([#56](https://github.com/prosody-events/prosody/issues/56)) ([4968118](https://github.com/prosody-events/prosody/commit/4968118b7761d9eed6291c8384fc7e0053eede5a))
* return keyed subsystem outcomes ([#67](https://github.com/prosody-events/prosody/issues/67)) ([91a4fc4](https://github.com/prosody-events/prosody/commit/91a4fc4730e1befbac6d87e8331000906bc367e3))
* **state:** expose published keyed state ([#51](https://github.com/prosody-events/prosody/issues/51)) ([1add1b7](https://github.com/prosody-events/prosody/commit/1add1b742a4118142ea536b96d3dc8237ae16897))
* **tracing:** retain OTel provider handles and add flush/shutdown ([#49](https://github.com/prosody-events/prosody/issues/49)) ([e9b492f](https://github.com/prosody-events/prosody/commit/e9b492fc6c75bafce4d28bbea205aebf5baaa2d3))


### Bug Fixes

* defer automatic peer address selection ([#63](https://github.com/prosody-events/prosody/issues/63)) ([da1665d](https://github.com/prosody-events/prosody/commit/da1665d5b82cfd1c60f418bc7ac3bc5899d2f95e))
* derive erased state codecs from payloads ([#62](https://github.com/prosody-events/prosody/issues/62)) ([9551102](https://github.com/prosody-events/prosody/commit/955110209d22691ae6a287a7d50655cad951c535))
* isolate coverage tests ([#64](https://github.com/prosody-events/prosody/issues/64)) ([0c95867](https://github.com/prosody-events/prosody/commit/0c958671f9f9f5f610edcefbb66a639cc5a8217a))
* isolate peer telemetry tests ([#65](https://github.com/prosody-events/prosody/issues/65)) ([d96b53a](https://github.com/prosody-events/prosody/commit/d96b53af1a0c8e9f9b0c0d4155e05f4fda6e28e1))


### Performance Improvements

* reduce Cassandra keyed-state allocations ([#69](https://github.com/prosody-events/prosody/issues/69)) ([0e76aa7](https://github.com/prosody-events/prosody/commit/0e76aa77a5a29bad5be59c9a3aaea58a1c94a5c2))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * prosody-macros bumped from 0.5.0 to 0.6.0

## [0.5.0](https://github.com/prosody-events/prosody/compare/prosody-v0.4.0...prosody-v0.5.0) (2026-07-21)


### Features

* **state:** durable per-key state for handlers ([#39](https://github.com/prosody-events/prosody/issues/39)) ([9813d7b](https://github.com/prosody-events/prosody/commit/9813d7bb674a8fc4849c5f1464bb2e596177061c))


### Bug Fixes

* **cassandra:** reverse-scan static-only LIMIT 1 reads on deferred_offsets and deferred_timers ([#43](https://github.com/prosody-events/prosody/issues/43)) ([327917d](https://github.com/prosody-events/prosody/commit/327917d9c11585a3b70d2d633cca5cfd5abbc5e5))
* **cassandra:** reverse-scan static-only LIMIT 1 reads on timer_segments ([#41](https://github.com/prosody-events/prosody/issues/41)) ([7beb628](https://github.com/prosody-events/prosody/commit/7beb628c60c9fccad1443db215ecd7e168dd0c19))
* **telemetry:** disable emitter in mock mode ([#45](https://github.com/prosody-events/prosody/issues/45)) ([b481766](https://github.com/prosody-events/prosody/commit/b481766adececc988ffbd6f454f5e63d18a08c0f))

## [0.4.0](https://github.com/prosody-events/prosody/compare/prosody-v0.3.0...prosody-v0.4.0) (2026-05-15)


### Features

* **oracle:** timer tag + CommitManager + dedup cache refactor ([#32](https://github.com/prosody-events/prosody/issues/32)) ([36bc1b2](https://github.com/prosody-events/prosody/commit/36bc1b2654bd5e668e1e7704ecf8d3a012fe67f9))
* **timers:** skip startup tombstone scan via slab watermark ([#34](https://github.com/prosody-events/prosody/issues/34)) ([e9a6941](https://github.com/prosody-events/prosody/commit/e9a694108d30e30790bc4dcc77ce7cfcb0e2b955))


### Bug Fixes

* **timers:** keep duplicate timer metadata consistent ([#35](https://github.com/prosody-events/prosody/issues/35)) ([8013f1b](https://github.com/prosody-events/prosody/commit/8013f1b3883c077951c3b55fdff70abc7b1f32d0))
* **timers:** keep timer tags internal ([#36](https://github.com/prosody-events/prosody/issues/36)) ([fd8f00a](https://github.com/prosody-events/prosody/commit/fd8f00a393aac51e0c4b7f9d210263245156c0f3))
* wait for Kafka topic metadata readiness ([#38](https://github.com/prosody-events/prosody/issues/38)) ([8180fb1](https://github.com/prosody-events/prosody/commit/8180fb13e93adef098f2cebbb73b488b6fe5cab7))

## [0.3.0](https://github.com/prosody-events/prosody/compare/prosody-v0.2.1...prosody-v0.3.0) (2026-05-07)


### Features

* **metrics:** add per-partition timer lag gauges ([#30](https://github.com/prosody-events/prosody/issues/30)) ([1ef9f00](https://github.com/prosody-events/prosody/commit/1ef9f005507f4478d46d6718c2cdf24be35321c0))

## [0.2.1](https://github.com/prosody-events/prosody/compare/prosody-v0.2.0...prosody-v0.2.1) (2026-04-30)


### Bug Fixes

* **defer:** enforce no-entry-after-empty contract across defer stores ([#28](https://github.com/prosody-events/prosody/issues/28)) ([2b57a69](https://github.com/prosody-events/prosody/commit/2b57a6981712859cb64ad20ca2a9d9d5f738b703))


### Performance Improvements

* **codec:** take Payload by value in serialize for zero-copy binary path ([#27](https://github.com/prosody-events/prosody/issues/27)) ([0fc68b7](https://github.com/prosody-events/prosody/commit/0fc68b73458af068388ba54e96060fdba5775175))

## [0.2.0](https://github.com/prosody-events/prosody/compare/prosody-v0.1.2...prosody-v0.2.0) (2026-04-28)


### Features

* **codec:** support custom wire formats via Codec trait ([#26](https://github.com/prosody-events/prosody/issues/26)) ([f98eeb2](https://github.com/prosody-events/prosody/commit/f98eeb2a716f7600187bdc1a6b948d79d31add76))
* **middleware:** apply hooks (after_commit / after_abort) on FallibleHandler ([#24](https://github.com/prosody-events/prosody/issues/24)) ([4b0f2de](https://github.com/prosody-events/prosody/commit/4b0f2de6fa21f30e2c4a64ec6ce4262ad7a4f0ad))


### Bug Fixes

* use client-side monotonic timestamps for Cassandra writes ([#25](https://github.com/prosody-events/prosody/issues/25)) ([f4a4ba2](https://github.com/prosody-events/prosody/commit/f4a4ba2fb60c285e3031562c464b3c1f543df62c))


### Performance Improvements

* **telemetry:** increase broadcast channel capacity to 32768 ([#19](https://github.com/prosody-events/prosody/issues/19)) ([9850295](https://github.com/prosody-events/prosody/commit/9850295d935086e134980f52fb3e44c624f1b537))

## [0.1.2](https://github.com/prosody-events/prosody/compare/prosody-v0.1.1...prosody-v0.1.2) (2026-04-20)


### Bug Fixes

* **consumer:** use MemoryLoader for defer middleware in mock mode ([#16](https://github.com/prosody-events/prosody/issues/16)) ([295dc0c](https://github.com/prosody-events/prosody/commit/295dc0c77af102ba471ebb596855d71ce52df2fd))


### Performance Improvements

* **defer:** eliminate get_next tombstone scans with static hints ([#18](https://github.com/prosody-events/prosody/issues/18)) ([f1a9a9b](https://github.com/prosody-events/prosody/commit/f1a9a9be46c21a5f76964969b978900a06fdd0d0))

## [0.1.1](https://github.com/prosody-events/prosody/compare/prosody-v0.1.0...prosody-v0.1.1) (2026-04-10)


### Performance Improvements

* eliminate slab scans from clear_and_schedule ([#13](https://github.com/prosody-events/prosody/issues/13)) ([23e7c26](https://github.com/prosody-events/prosody/commit/23e7c26af2453dbadaa4ed9ea92371294bd23936))

## 0.1.0 (2026-04-09)


### Features

* add deduplication cache to producer ([#67](https://github.com/prosody-events/prosody/issues/67)) ([dbc4ca8](https://github.com/prosody-events/prosody/commit/dbc4ca86ee78ebfcf570a5c5080ff64b186a8a49))
* add prelude module and promote re-exports ([#8](https://github.com/prosody-events/prosody/issues/8)) ([c28769e](https://github.com/prosody-events/prosody/commit/c28769ea22b2331e01333599ba168004fae848b9))
* add QoS middleware for fair scheduling, deferred retry, and monopolization prevention ([#129](https://github.com/prosody-events/prosody/issues/129)) ([4be7757](https://github.com/prosody-events/prosody/commit/4be77572ad2e3105c8badf82b6b87257d88cbb95))
* add source system deduplication and upgrade dependencies ([#72](https://github.com/prosody-events/prosody/issues/72)) ([c9b987b](https://github.com/prosody-events/prosody/commit/c9b987b800908c1741e3c247a2a80d561fbbe701))
* add SystemTime conversions for CompactDateTime ([#138](https://github.com/prosody-events/prosody/issues/138)) ([07748b6](https://github.com/prosody-events/prosody/commit/07748b69fb8e2bc86f953823ad9469968f4887f9))
* add timer defer middleware for non-blocking key retry ([#134](https://github.com/prosody-events/prosody/issues/134)) ([438fedb](https://github.com/prosody-events/prosody/commit/438fedb5fa8e58f4f754f09c30dd43514723e0c8))
* **admin:** support delete topics ([#42](https://github.com/prosody-events/prosody/issues/42)) ([c5c7284](https://github.com/prosody-events/prosody/commit/c5c728412829eefed2978952a4ec67673c3f9e89))
* allow tasks to listen for partition shutdown ([6647f4e](https://github.com/prosody-events/prosody/commit/6647f4e3ee1110736cde825d0131183a1a7d4a6c))
* basic consumer messages and offset tracking ([9470eba](https://github.com/prosody-events/prosody/commit/9470ebacd5d6083d2f7a2ef8240dfe020bfc113a))
* basic poll loop ([7eed788](https://github.com/prosody-events/prosody/commit/7eed788d5e074943f696fdf8d2842199a2cedbb7))
* best-effort mode ([#62](https://github.com/prosody-events/prosody/issues/62)) ([77b55db](https://github.com/prosody-events/prosody/commit/77b55db4658d20a61f6a88d04fd05f65fa7a9d19))
* **cache:** replace LRU with Quick Cache and fix idempotence race condition ([#93](https://github.com/prosody-events/prosody/issues/93)) ([37d8c6a](https://github.com/prosody-events/prosody/commit/37d8c6af6765f42fc6124917adc9bde6086b1f34))
* CI ([#1](https://github.com/prosody-events/prosody/issues/1)) ([194dca6](https://github.com/prosody-events/prosody/commit/194dca609ef331615bf0a63e4289e6305790396d))
* **combined:** don’t require exclusive access for subscription and unsubscription ([#33](https://github.com/prosody-events/prosody/issues/33)) ([f207f65](https://github.com/prosody-events/prosody/commit/f207f65c481d95d5b79bdabc959c2f94ff3b7ce4))
* **combined:** Implement CombinedClient for unified producer and consumer operations ([#31](https://github.com/prosody-events/prosody/issues/31)) ([c9052cc](https://github.com/prosody-events/prosody/commit/c9052cc5304bd066dfcb99752be1581b8e6a11ba))
* commit offsets ([211dac6](https://github.com/prosody-events/prosody/commit/211dac67c69fcaa9e803be7852f1be25b0e748e7))
* configurable OTel span relation for message and timer execution ([#161](https://github.com/prosody-events/prosody/issues/161)) ([e528e7c](https://github.com/prosody-events/prosody/commit/e528e7cb95cb1fe57b5601dd291b88b41dcfd1b8))
* consumer interface and config ([2039eeb](https://github.com/prosody-events/prosody/commit/2039eebfdf2c943bb23c2a09d73444aebcf21fc6))
* **consumer:** add event type filtering ([#73](https://github.com/prosody-events/prosody/issues/73)) ([0d7c964](https://github.com/prosody-events/prosody/commit/0d7c964222cf4baa2408d708dc111cc81dfe67ce))
* **consumer:** add health check probes and stall detection ([#55](https://github.com/prosody-events/prosody/issues/55)) ([e975c86](https://github.com/prosody-events/prosody/commit/e975c86a5ec3f3ab31ceddd941683d1afe8b7712))
* **consumer:** add poll and partition event loops to liveness checks ([#88](https://github.com/prosody-events/prosody/issues/88)) ([79da6bf](https://github.com/prosody-events/prosody/commit/79da6bf9b42ce00577fc5c4f800bb0c80d18bfae))
* **consumer:** add shutdown timeout parameter ([#78](https://github.com/prosody-events/prosody/issues/78)) ([901a1ab](https://github.com/prosody-events/prosody/commit/901a1abfbfd690e2b4cda4b6888c63994d281a3c))
* **consumer:** Add timer scheduling system ([#97](https://github.com/prosody-events/prosody/issues/97)) ([742d53e](https://github.com/prosody-events/prosody/commit/742d53e0fdcf551c0ce4b4a7315de01dd5e8172f))
* **consumer:** Improve error handling and shutdown process ([#26](https://github.com/prosody-events/prosody/issues/26)) ([793773e](https://github.com/prosody-events/prosody/commit/793773e754446a1e563d4d49e738b4b4fb322a2e))
* expose error types for public API consumption ([#139](https://github.com/prosody-events/prosody/issues/139)) ([1419471](https://github.com/prosody-events/prosody/commit/141947141539570932478f15981e3b08065919ef))
* expose rdkafka feature flags ([#140](https://github.com/prosody-events/prosody/issues/140)) ([e771ff2](https://github.com/prosody-events/prosody/commit/e771ff2c5fbeb4b0a3b4237072614baf322f85cd))
* expose rdkafka features ([#109](https://github.com/prosody-events/prosody/issues/109)) ([e2bef16](https://github.com/prosody-events/prosody/commit/e2bef16857d0ee4116851ee6b669094e621a5f83))
* expose source system ([#120](https://github.com/prosody-events/prosody/issues/120)) ([6d85e0a](https://github.com/prosody-events/prosody/commit/6d85e0a4432fb6e5fbf2da4158f57bd3a1b6af4e))
* grace period between dispatch halt and handler cancellation ([#160](https://github.com/prosody-events/prosody/issues/160)) ([7d4e2da](https://github.com/prosody-events/prosody/commit/7d4e2da3210773c991e455951f490f95fe5ebdb2))
* handle rebalance ([b20410e](https://github.com/prosody-events/prosody/commit/b20410e399361dc427eb29f02ea7a0ebdc97c0e1))
* **high-level:** introduce HighLevelClient and admin functionality ([#38](https://github.com/prosody-events/prosody/issues/38)) ([ab6ca00](https://github.com/prosody-events/prosody/commit/ab6ca008c53e46df94fd11e31015baec9d848f87))
* improve config error message and disable probes on mock ([#91](https://github.com/prosody-events/prosody/issues/91)) ([6d9b3e7](https://github.com/prosody-events/prosody/commit/6d9b3e79cb19266584f9456dae6b0ae1af7afc51))
* include more admin client features ([#125](https://github.com/prosody-events/prosody/issues/125)) ([babd895](https://github.com/prosody-events/prosody/commit/babd8952138501b66be40b9194732cda9727721a))
* keyed offset tracking ([cf0d388](https://github.com/prosody-events/prosody/commit/cf0d38815c7fb7cb5b24263cccdad2a2aa65b4e9))
* partition manager ([a443996](https://github.com/prosody-events/prosody/commit/a443996d1fa47ad5d916e8dcdc56b7811658164c))
* **partition-manager:** add deduplication ([#63](https://github.com/prosody-events/prosody/issues/63)) ([2bc8698](https://github.com/prosody-events/prosody/commit/2bc8698448ec3c786662cbab382c193c96c13933))
* per-timer-type semaphores ([#152](https://github.com/prosody-events/prosody/issues/152)) ([c44a2f3](https://github.com/prosody-events/prosody/commit/c44a2f3c0981e28adee9df768ccff1eadf5c2256))
* persistent deduplication middleware ([#155](https://github.com/prosody-events/prosody/issues/155)) ([4b1b38c](https://github.com/prosody-events/prosody/commit/4b1b38c0ef4f0cdeb07a181aa0c4481b0a275808))
* producer ([9e069ed](https://github.com/prosody-events/prosody/commit/9e069edad29ff0beaf4a4cc86f2761a2b10b4400))
* propagate trace spans on receive ([c10ec20](https://github.com/prosody-events/prosody/commit/c10ec2090d1e802a3079fe51ab0cd96f463c9e26))
* support regex topic subscriptions ([#115](https://github.com/prosody-events/prosody/issues/115)) ([55d72fe](https://github.com/prosody-events/prosody/commit/55d72fe7aa8727c5cb7d9001c010b87dea94fdfe))
* surface consumer configuration errors at subscribe time ([#153](https://github.com/prosody-events/prosody/issues/153)) ([4abc259](https://github.com/prosody-events/prosody/commit/4abc2597dd9f678f922178a08486570ec247d5fc))
* telemetry for message and timer lifecycles ([#148](https://github.com/prosody-events/prosody/issues/148)) ([22d853f](https://github.com/prosody-events/prosody/commit/22d853f651fa336db98f548ffb04514ad672e87f))
* timer cancel telemetry and emitter performance ([#151](https://github.com/prosody-events/prosody/issues/151)) ([98b8d88](https://github.com/prosody-events/prosody/commit/98b8d880341711708d5e6bc8973cabf1ed2a7b6c))
* **tracing:** allow subscriber layer injection ([#34](https://github.com/prosody-events/prosody/issues/34)) ([89bebf9](https://github.com/prosody-events/prosody/commit/89bebf97babc08681be7a3d4dd62cbe0079c9b4d))
* validate config ([401c671](https://github.com/prosody-events/prosody/commit/401c671f89fee8194ecb55f7d3234b7fe89268c1))


### Bug Fixes

* actually use stall threshold ([#79](https://github.com/prosody-events/prosody/issues/79)) ([1f2bdb9](https://github.com/prosody-events/prosody/commit/1f2bdb92cf6cc8bf247ca684f202cffcaaa4c5d7))
* add context to quickcheck failure messages in keyed test ([#144](https://github.com/prosody-events/prosody/issues/144)) ([e903208](https://github.com/prosody-events/prosody/commit/e903208f15188fac2347ec16d1e06fc9853ae9cf))
* add continue on error to CodeQL ([dd857da](https://github.com/prosody-events/prosody/commit/dd857dadc807fbffd5f26210592cbf58698950d2))
* add lock re-acquire with backoff ([06a8a8a](https://github.com/prosody-events/prosody/commit/06a8a8ada03c4d241273815e5a2e5f424766cd2e))
* add read permission ([04753e8](https://github.com/prosody-events/prosody/commit/04753e8ce8951b62a274b74275dc9f21d3eb4fb7))
* add test healthchecks ([#100](https://github.com/prosody-events/prosody/issues/100)) ([6994d21](https://github.com/prosody-events/prosody/commit/6994d21bc0af32d4a05353759ca1a0146fbb7135))
* allow CMAKE to be disabled ([#105](https://github.com/prosody-events/prosody/issues/105)) ([3cd8e50](https://github.com/prosody-events/prosody/commit/3cd8e50900b9ce6a2b54b7b3e0a213cf361c8aa2))
* avoid converting attributes to strings ([#50](https://github.com/prosody-events/prosody/issues/50)) ([d76ddcf](https://github.com/prosody-events/prosody/commit/d76ddcfa115f45a036e8052bd4c5beafbb207759))
* bootstrap ([#24](https://github.com/prosody-events/prosody/issues/24)) ([dc19841](https://github.com/prosody-events/prosody/commit/dc19841eb01c9fe1eaf513f50925f33d2a131a5b))
* build with cmake 4.x ([#89](https://github.com/prosody-events/prosody/issues/89)) ([5f69cef](https://github.com/prosody-events/prosody/commit/5f69ceffef9eb546002369ac25c2d9e2ad3d1620))
* cache parent context instead of span in Kafka loader ([#133](https://github.com/prosody-events/prosody/issues/133)) ([af75425](https://github.com/prosody-events/prosody/commit/af754255ede9d50db6a785b44e8cece9f74000a9))
* **cache:** eliminate value race in produce ([#94](https://github.com/prosody-events/prosody/issues/94)) ([46298bc](https://github.com/prosody-events/prosody/commit/46298bc59b6bac142f3c52e223445ddd4c2823db))
* check shutdown before attempting a retry ([#77](https://github.com/prosody-events/prosody/issues/77)) ([ff49466](https://github.com/prosody-events/prosody/commit/ff494669ffb5597f0c4fe0bfff60aee7a783b709))
* combined client changes ([#32](https://github.com/prosody-events/prosody/issues/32)) ([4cb4cc4](https://github.com/prosody-events/prosody/commit/4cb4cc4c55bb0d94325719486c0b52dde184af40))
* **consumer:** defer all offset commits to librdkafka ([#87](https://github.com/prosody-events/prosody/issues/87)) ([180f7a5](https://github.com/prosody-events/prosody/commit/180f7a5142e0410e65da384a60c0a4e8717657c3))
* **consumer:** don't commit final offsets during a rebalance ([#85](https://github.com/prosody-events/prosody/issues/85)) ([7892667](https://github.com/prosody-events/prosody/commit/789266734b319ec3794edb16cf294db63caae317))
* **consumer:** don’t try to commit an empty offset list ([#86](https://github.com/prosody-events/prosody/issues/86)) ([a23fe05](https://github.com/prosody-events/prosody/commit/a23fe05de5c7f74df1615fa69c15dd49ff03198b))
* **consumer:** push all messages through offset tracking at stream consumption time ([#83](https://github.com/prosody-events/prosody/issues/83)) ([06514a3](https://github.com/prosody-events/prosody/commit/06514a3e34bb59dfdcc1e8066915b232926a81ee))
* correct docs badge URL to include crate subdirectory ([#5](https://github.com/prosody-events/prosody/issues/5)) ([7afc3b0](https://github.com/prosody-events/prosody/commit/7afc3b0553ced393520bb556d129413f31b04da9))
* deadlock ([#75](https://github.com/prosody-events/prosody/issues/75)) ([ec8553f](https://github.com/prosody-events/prosody/commit/ec8553fb8df3586e7641c0703640d1aeb2b330b6))
* deduplicate messages on permanent handler errors ([#163](https://github.com/prosody-events/prosody/issues/163)) ([78bd402](https://github.com/prosody-events/prosody/commit/78bd402d52e311319861237bbe909f19ae2ad874))
* demote non-failure condition from error to debug ([#65](https://github.com/prosody-events/prosody/issues/65)) ([a32e5a9](https://github.com/prosody-events/prosody/commit/a32e5a90b86f9f9d6ccb0f0c2e4d647a859bc3a9))
* distinguish shutdown from cancellation in retry middleware ([#135](https://github.com/prosody-events/prosody/issues/135)) ([385ceea](https://github.com/prosody-events/prosody/commit/385ceea16e01fd7494970c6ab9a4038e2625c799))
* distributed lock for migrations ([4f1e608](https://github.com/prosody-events/prosody/commit/4f1e60837e7cc50ee1c95d966c43da958791520d))
* documentation link ([ec33041](https://github.com/prosody-events/prosody/commit/ec3304154c40c5f77257234889e056971bb25d86))
* don’t check for topics when mocking ([#44](https://github.com/prosody-events/prosody/issues/44)) ([64ef275](https://github.com/prosody-events/prosody/commit/64ef2751e1677b223549c9040f0457f985a93dff))
* don’t execute context methods when we’re shutting down ([#106](https://github.com/prosody-events/prosody/issues/106)) ([92dd604](https://github.com/prosody-events/prosody/commit/92dd604bbc07f526f5a2eacba3cc568c8e73d418))
* don’t fail if coverage artifact is not found ([6d1ff90](https://github.com/prosody-events/prosody/commit/6d1ff9043014264e30179ca6d52348fecdacd3d2))
* don't use SIMD JSON for ARM7 architectures ([#45](https://github.com/prosody-events/prosody/issues/45)) ([502bdf4](https://github.com/prosody-events/prosody/commit/502bdf4e5b128d64fd1e1a8fdfa84e4fe55b40c2))
* downgrade span parent extraction failures to debug level ([#132](https://github.com/prosody-events/prosody/issues/132)) ([32ea6c2](https://github.com/prosody-events/prosody/commit/32ea6c2e888d8cfabc68166b50f57007a17d11da))
* drop db span visibility to reduce noise ([#121](https://github.com/prosody-events/prosody/issues/121)) ([847b130](https://github.com/prosody-events/prosody/commit/847b13056227d3d682742df37a10c7e7f982164e))
* eager semaphore permit release ([#126](https://github.com/prosody-events/prosody/issues/126)) ([8ad5a30](https://github.com/prosody-events/prosody/commit/8ad5a30fbb04f097aed55d1a5574b47d88a14a0e))
* ensure mock server has topics ([#103](https://github.com/prosody-events/prosody/issues/103)) ([d7dfa47](https://github.com/prosody-events/prosody/commit/d7dfa47d31bdd942f14fe974bdfb5a2f85e42d20))
* env var description ([c028a35](https://github.com/prosody-events/prosody/commit/c028a352d10c40b4108a9bf349c62e04bc7b97a2))
* environment variable fallbacks ([#76](https://github.com/prosody-events/prosody/issues/76)) ([93c35b7](https://github.com/prosody-events/prosody/commit/93c35b72b412a721a29162c7d9455a874b7405c6))
* **failure:** ensure strategies short circuit upon shutdown ([#37](https://github.com/prosody-events/prosody/issues/37)) ([25e27bb](https://github.com/prosody-events/prosody/commit/25e27bbacafcaa87e7b0790dccabd433d778f0d0))
* graceful shutdown for slab_loader background task ([#143](https://github.com/prosody-events/prosody/issues/143)) ([87f6989](https://github.com/prosody-events/prosody/commit/87f6989a2d7c64d70f5772fcee5d3889e5d82875))
* improve test logging error handling and table naming ([#102](https://github.com/prosody-events/prosody/issues/102)) ([1332ce8](https://github.com/prosody-events/prosody/commit/1332ce89c6ff36aa29b0e3919f1d4bf4f882d6dd))
* increase default stall threshold from 15s to 5m ([#64](https://github.com/prosody-events/prosody/issues/64)) ([90806e0](https://github.com/prosody-events/prosody/commit/90806e0265511175d653b6d99c99be1b4028b1a5))
* invalidate context and spans after processing ([#124](https://github.com/prosody-events/prosody/issues/124)) ([494af97](https://github.com/prosody-events/prosody/commit/494af97f143492aafc72b9b81986077e6e05d1ff))
* library name collisions ([ab26721](https://github.com/prosody-events/prosody/commit/ab267219feec26313395d68f4dc964623d4aadd9))
* log OTEL initialization errors ([#108](https://github.com/prosody-events/prosody/issues/108)) ([833c6a2](https://github.com/prosody-events/prosody/commit/833c6a26349b0d77679928471713a18d90bf1e78))
* look for badge ([14da309](https://github.com/prosody-events/prosody/commit/14da3094dd23dae16aef7ce0a6600123ae8526b4))
* migrate CI, add release automation, and fix docs examples ([#1](https://github.com/prosody-events/prosody/issues/1)) ([4f480de](https://github.com/prosody-events/prosody/commit/4f480def038c86307d19e425e354b609d5a0fbe7))
* migrate release-please to v4 with config files ([#6](https://github.com/prosody-events/prosody/issues/6)) ([7a4581e](https://github.com/prosody-events/prosody/commit/7a4581e18e287bc2053b6fdaa15e50f84bb8980f))
* mocking ([#61](https://github.com/prosody-events/prosody/issues/61)) ([b20c9c5](https://github.com/prosody-events/prosody/commit/b20c9c514ecb85be4e084fddbdedebf8be1b44f8))
* prevent committing during a rebalance ([#81](https://github.com/prosody-events/prosody/issues/81)) ([a3254b6](https://github.com/prosody-events/prosody/commit/a3254b6ec2c01debbff2e91e62362c024cbd1ba3))
* prevent cross-topic key collisions from distorting decisions ([#131](https://github.com/prosody-events/prosody/issues/131)) ([09d9959](https://github.com/prosody-events/prosody/commit/09d99597638cd40b72cfa5616a243a83d099d092))
* prevent deleting new timer being scheduled ([#128](https://github.com/prosody-events/prosody/issues/128)) ([9aa4886](https://github.com/prosody-events/prosody/commit/9aa48866fbef8ac3c5020298056ee96a9b1e2fea))
* prevent false OffsetDeleted errors from concurrent loader requests ([#147](https://github.com/prosody-events/prosody/issues/147)) ([d21e645](https://github.com/prosody-events/prosody/commit/d21e645c8a644b28aa60178c7b8625201d93006f))
* **producer:** properly configure producer based on mode ([#36](https://github.com/prosody-events/prosody/issues/36)) ([2589701](https://github.com/prosody-events/prosody/commit/2589701836657a1e3d64fe2930b0f29618e8d5bd))
* promote transient errors to terminal during partition shutdown ([#158](https://github.com/prosody-events/prosody/issues/158)) ([72d85b5](https://github.com/prosody-events/prosody/commit/72d85b55bc4d5357f094b9b9cf8ed4b1250c2289))
* README example ([#40](https://github.com/prosody-events/prosody/issues/40)) ([68cf274](https://github.com/prosody-events/prosody/commit/68cf274b9d108cf37dae513a5e9023eb7d968d80))
* refresh trigger span on TriggerQueue dedup ([#159](https://github.com/prosody-events/prosody/issues/159)) ([d71d184](https://github.com/prosody-events/prosody/commit/d71d184da0c2b74c6cc534b3aeae476a0989d355))
* remove coverage report ([#16](https://github.com/prosody-events/prosody/issues/16)) ([5ba297f](https://github.com/prosody-events/prosody/commit/5ba297fe62a7019d47a415447ea41b839492b005))
* remove OTEL TLS ([#110](https://github.com/prosody-events/prosody/issues/110)) ([4fdbc3f](https://github.com/prosody-events/prosody/commit/4fdbc3f2eafd8ca0a0d771c7eb4c7997cb64dbf3))
* remove Scylla TLS for the time being due to build errors ([#99](https://github.com/prosody-events/prosody/issues/99)) ([6954b94](https://github.com/prosody-events/prosody/commit/6954b94c363c0a8d1cbc3e699dc4f6f22df26bc3))
* remove span enters that cross await points ([#122](https://github.com/prosody-events/prosody/issues/122)) ([d9066a1](https://github.com/prosody-events/prosody/commit/d9066a106a58711086af16b9c2b2a6c882036947))
* rename PROSODY_SCHEDULER_MAX_WAIT_SECS to PROSODY_SCHEDULER_MAX_WAIT ([#130](https://github.com/prosody-events/prosody/issues/130)) ([46fa386](https://github.com/prosody-events/prosody/commit/46fa386dcfe351ab83158e742a43d96ff0a4f7d4))
* resume partitions after rebalance assignment ([#136](https://github.com/prosody-events/prosody/issues/136)) ([5a178c4](https://github.com/prosody-events/prosody/commit/5a178c4aeacc13a55655d4025b2fb540b78a3f6b))
* rust-rdkafka[#681](https://github.com/prosody-events/prosody/issues/681) ([32608e7](https://github.com/prosody-events/prosody/commit/32608e7fff777577dab2f3d21e75376f6764b075))
* schedule the new timer before deleting the old timers ([#127](https://github.com/prosody-events/prosody/issues/127)) ([ddcaf00](https://github.com/prosody-events/prosody/commit/ddcaf00dfbb539b520430de19e0dc3f453cb9030))
* skip Inline→Overflow promotion when insert time matches existing inline ([#156](https://github.com/prosody-events/prosody/issues/156)) ([a3c04d6](https://github.com/prosody-events/prosody/commit/a3c04d661b93ed7332c55e3739f5de2745ae3e2a))
* support all OTEL protocols and use WebPKI certs ([#107](https://github.com/prosody-events/prosody/issues/107)) ([d11d1d3](https://github.com/prosody-events/prosody/commit/d11d1d3e74769e1f70327f12ae12c7507adbc15e))
* telemetry event_time uses millisecond precision with Z suffix ([#150](https://github.com/prosody-events/prosody/issues/150)) ([cc5f003](https://github.com/prosody-events/prosody/commit/cc5f003b0b957d1b9ba4fc55abd38dbf670ae85e))
* temporarily copy crate readme until bindings are complete ([#9](https://github.com/prosody-events/prosody/issues/9)) ([8b046a6](https://github.com/prosody-events/prosody/commit/8b046a60ab546d086f766ef8642906cef56635a4))
* terminate retry pauses on shutdown and extend max retry delay ([#66](https://github.com/prosody-events/prosody/issues/66)) ([31622c7](https://github.com/prosody-events/prosody/commit/31622c79fcd75bf9b76c8f2e84f183bdc46292ec))
* update badge URLs to prosody-events org ([#4](https://github.com/prosody-events/prosody/issues/4)) ([12eeae5](https://github.com/prosody-events/prosody/commit/12eeae586b3674d1b1002a64fe42d460e8d03a97))
* update repository references from cincpro to prosody-events ([#7](https://github.com/prosody-events/prosody/issues/7)) ([a0be2ef](https://github.com/prosody-events/prosody/commit/a0be2ef877e3dfcdbe0cc4d75bcc58056cfa24a6))
* upgrade codeql to v2 ([bac3032](https://github.com/prosody-events/prosody/commit/bac30321290c58eeefa6d594ef987a025ffb227f))
* upload codeql to v3 ([ef89ec3](https://github.com/prosody-events/prosody/commit/ef89ec3a08b02732492bf248bb5c6d0a988cbd1e))
* use a distributed lock for migrations ([#111](https://github.com/prosody-events/prosody/issues/111)) ([f9b1bec](https://github.com/prosody-events/prosody/commit/f9b1bec27e27ff2a46654a1d4315f9eecbd145ae))
* use GH_PAT org secret for release-please token ([#2](https://github.com/prosody-events/prosody/issues/2)) ([e8e2961](https://github.com/prosody-events/prosody/commit/e8e296130acffac30d799737176b3e1fdcf42e3a))
* use relative badge link ([#8](https://github.com/prosody-events/prosody/issues/8)) ([97f65ea](https://github.com/prosody-events/prosody/commit/97f65eaffaa8d7131dda7c9ec76d990c74b5dbeb))


### Performance Improvements

* **consumer:** add global bounded message buffering ([#117](https://github.com/prosody-events/prosody/issues/117)) ([3d7c42f](https://github.com/prosody-events/prosody/commit/3d7c42f73b82a27a51d2359272ea534dc45886c8))
* **consumer:** add maximum global concurrency bound ([#82](https://github.com/prosody-events/prosody/issues/82)) ([586f995](https://github.com/prosody-events/prosody/commit/586f9951c9dc4826493d01d871f8eb03157960cb))
* don’t commit on every poll ([aed8531](https://github.com/prosody-events/prosody/commit/aed853143a623d40697759098ef18fb49d480e69))
* ensure message processing cooperates with the Tokio scheduler ([#114](https://github.com/prosody-events/prosody/issues/114)) ([c69e5bd](https://github.com/prosody-events/prosody/commit/c69e5bdaec6b7068f05d48f33a68b1f7ef2bbcea))
* fix shutdown timeout short-circuit ([8cc8542](https://github.com/prosody-events/prosody/commit/8cc8542f6107997c0fe2f40eed5635cb267487cf))
* global dedup cache shared across partitions ([#157](https://github.com/prosody-events/prosody/issues/157)) ([6c0cbfe](https://github.com/prosody-events/prosody/commit/6c0cbfedc389a97f74a1d7353373d46a9e7b3232))
* introduce slab load jitter ([#112](https://github.com/prosody-events/prosody/issues/112)) ([dfeb633](https://github.com/prosody-events/prosody/commit/dfeb633d68e4059034ba04bb8d2e622c990e5afc))
* lower the cost of cloning messages ([#30](https://github.com/prosody-events/prosody/issues/30)) ([47bf4b8](https://github.com/prosody-events/prosody/commit/47bf4b88942f0bcce8da6086485241c922a84cdf))
* **producer:** remove duplicate key allocations ([#95](https://github.com/prosody-events/prosody/issues/95)) ([5938e0b](https://github.com/prosody-events/prosody/commit/5938e0bbc949dd8456605e0aa0045e57a0f4b79b))
* protect streams with coop scheduling ([#119](https://github.com/prosody-events/prosody/issues/119)) ([50d2530](https://github.com/prosody-events/prosody/commit/50d25304fa023bb3e7ae6d25af18d7a807cc35c8))
* reduce timer read tail latency and compaction load ([#141](https://github.com/prosody-events/prosody/issues/141)) ([51e2886](https://github.com/prosody-events/prosody/commit/51e288650019443e7db99cb235a374292ed26ca1))
* shutdown all partitions concurrently ([e3b4bfe](https://github.com/prosody-events/prosody/commit/e3b4bfe4d87124169891c0fd1d58f397c79dffae))
* use SIMD acceleration for JSON serialization and deserialization ([#41](https://github.com/prosody-events/prosody/issues/41)) ([a155dc6](https://github.com/prosody-events/prosody/commit/a155dc667106c8baf28d794ded5eb0b1fa3d6b32))
