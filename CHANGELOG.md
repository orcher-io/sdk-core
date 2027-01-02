# Changelog

## [0.30.3](https://github.com/orcher-io/sdk-core/compare/v0.30.2...v0.30.3) (2027-01-02)


### Features

* **client:** warn when a workflow is started on a queue no worker polls ([#319](https://github.com/orcher-io/sdk-core/issues/319)) ([815a3c8](https://github.com/orcher-io/sdk-core/commit/815a3c820f80860d66aa2af3dc4769a23163131d))


### Bug Fixes

* **worker:** keep a log line one line ([#321](https://github.com/orcher-io/sdk-core/issues/321)) ([c593e60](https://github.com/orcher-io/sdk-core/commit/c593e60f2cc19463fc84bcd66ddef4f3329502cb))
* **worker:** keep log lines one line in their fields too ([#322](https://github.com/orcher-io/sdk-core/issues/322)) ([c639115](https://github.com/orcher-io/sdk-core/commit/c639115987887f9d8673b079061cf033f92cf652))

## [0.30.2](https://github.com/orcher-io/sdk-core/compare/v0.30.1...v0.30.2) (2027-01-01)


### Features

* **capi:** add orcher_host_wire_metrics, the worker's wire metrics for C and Java ([#313](https://github.com/orcher-io/sdk-core/issues/313)) ([3ec946e](https://github.com/orcher-io/sdk-core/commit/3ec946ee105464de3897895e37b43935d5341df8))
* **client:** let a caller name an update's id ([#314](https://github.com/orcher-io/sdk-core/issues/314)) ([7962585](https://github.com/orcher-io/sdk-core/commit/7962585f4387e2ba3b6546433bd8060296fb938f))
* **worker:** tell the actor service how often the worker heartbeats ([#316](https://github.com/orcher-io/sdk-core/issues/316)) ([38b8e96](https://github.com/orcher-io/sdk-core/commit/38b8e96f8b920c571f9a0e1e37d2655b29ca4952))


### Bug Fixes

* **client:** name a missing or taken workflow without Rust's None and Some ([#317](https://github.com/orcher-io/sdk-core/issues/317)) ([e895958](https://github.com/orcher-io/sdk-core/commit/e89595887b28caca9bd746712795c73058ae3254))

## [0.30.1](https://github.com/orcher-io/sdk-core/compare/v0.30.0...v0.30.1) (2026-12-31)


### Bug Fixes

* **client:** send a query or update again when a stopping engine took it back ([#311](https://github.com/orcher-io/sdk-core/issues/311)) ([4686fd7](https://github.com/orcher-io/sdk-core/commit/4686fd7081823ad47b9200f6acb8831217fca61e))
* **worker:** count a task the engine hands back with a completion as a polled one ([#309](https://github.com/orcher-io/sdk-core/issues/309)) ([8c36cbb](https://github.com/orcher-io/sdk-core/commit/8c36cbb91851c1aab926aa4bf123591e1a226cdc))
* **worker:** log one start line at info and nothing per poller or activation ([#308](https://github.com/orcher-io/sdk-core/issues/308)) ([d3555ca](https://github.com/orcher-io/sdk-core/commit/d3555ca7532113272520a7dd2ec8a6c1be843b96))
* **worker:** return to the stream once it opens again after a fallback ([#312](https://github.com/orcher-io/sdk-core/issues/312)) ([0a94d25](https://github.com/orcher-io/sdk-core/commit/0a94d25b671b740e27658e271bfbc4f818c29ef6))
* **worker:** send a missed actor heartbeat again after a second ([#304](https://github.com/orcher-io/sdk-core/issues/304)) ([b6370c2](https://github.com/orcher-io/sdk-core/commit/b6370c2f87d4d58ed8b986f04988f04dc8400513))

## [0.30.0](https://github.com/orcher-io/sdk-core/compare/v0.29.2...v0.30.0) (2026-12-29)


### ⚠ BREAKING CHANGES

* **kernel:** refuse an answer in which two calls make one step ([#300](https://github.com/orcher-io/sdk-core/issues/300))

### Bug Fixes

* **client:** list no run for a filter of unknown alone ([#305](https://github.com/orcher-io/sdk-core/issues/305)) ([838329a](https://github.com/orcher-io/sdk-core/commit/838329a779787ba4f715311b3910d43f0420cf58))
* **kernel:** accept replayed children when refusing a shared step id ([#301](https://github.com/orcher-io/sdk-core/issues/301)) ([897dac3](https://github.com/orcher-io/sdk-core/commit/897dac3a9eff0dd02d96d8cf4cf57285e28e1582))
* **kernel:** refuse an answer in which two calls make one step ([#300](https://github.com/orcher-io/sdk-core/issues/300)) ([0ae1e13](https://github.com/orcher-io/sdk-core/commit/0ae1e13cc6ef89487da14b7009572b0dc162ebbb))
* **verify:** keep the contract action's ports out of the outgoing range ([#302](https://github.com/orcher-io/sdk-core/issues/302)) ([cc349fe](https://github.com/orcher-io/sdk-core/commit/cc349fea5f38bd210e73fdb8c39bfa676d6a207c))
* **verify:** let the contract action build from another repository's job ([#298](https://github.com/orcher-io/sdk-core/issues/298)) ([350859b](https://github.com/orcher-io/sdk-core/commit/350859b5c9af0c56a875e4237a554d1107ce87d0))
* **verify:** run the newest engine release that has an image ([#306](https://github.com/orcher-io/sdk-core/issues/306)) ([7da7781](https://github.com/orcher-io/sdk-core/commit/7da778167ceb64ec349a8adda80125d979d347cd))
* **worker:** pause before handing back an activation the SDK could not process ([#303](https://github.com/orcher-io/sdk-core/issues/303)) ([5092414](https://github.com/orcher-io/sdk-core/commit/5092414a532213b8e6a7e8de126051cb31791a65))

## [0.29.2](https://github.com/orcher-io/sdk-core/compare/v0.29.1...v0.29.2) (2026-12-28)


### Features

* **verify:** run every contract scenario, workers included, from one CI action ([#293](https://github.com/orcher-io/sdk-core/issues/293)) ([f831904](https://github.com/orcher-io/sdk-core/commit/f8319042ecf6b31595f7691ac6a4fc1d5a4e6452))


### Bug Fixes

* **verify:** let a stopped worker finish its graceful stop ([#296](https://github.com/orcher-io/sdk-core/issues/296)) ([d91c7ae](https://github.com/orcher-io/sdk-core/commit/d91c7ae042a8e0896e75671a6581dc59e77809e0))
* **worker:** send a task's last heartbeat details before its result ([#294](https://github.com/orcher-io/sdk-core/issues/294)) ([873ddc0](https://github.com/orcher-io/sdk-core/commit/873ddc05bb71f8ca63c48bde0fbd138c0ba210d9))

## [0.29.1](https://github.com/orcher-io/sdk-core/compare/v0.29.0...v0.29.1) (2026-12-27)


### Features

* **capi:** replay recorded activations from C and Java ([#285](https://github.com/orcher-io/sdk-core/issues/285)) ([712cb41](https://github.com/orcher-io/sdk-core/commit/712cb41ac7a04e7dd9abe537803e7147ab1f0695))
* **worker:** close a session once its workflow has ended ([#290](https://github.com/orcher-io/sdk-core/issues/290)) ([b730337](https://github.com/orcher-io/sdk-core/commit/b7303374371988fadbcacf9eca988a738ab70711))
* **worker:** read a journal too large for one message in parts ([#284](https://github.com/orcher-io/sdk-core/issues/284)) ([03785c0](https://github.com/orcher-io/sdk-core/commit/03785c0bcbd72eff4c7211912fe58780a0f015dd))


### Bug Fixes

* **client:** let an actor call last as long as its operation may ([#288](https://github.com/orcher-io/sdk-core/issues/288)) ([5347f17](https://github.com/orcher-io/sdk-core/commit/5347f17a3c4016b98fae8dd0dc3ea8ab6153a14f))
* **client:** send a namespace's retention period in the field the engine applies ([#289](https://github.com/orcher-io/sdk-core/issues/289)) ([ec00059](https://github.com/orcher-io/sdk-core/commit/ec0005944cf7e472b774be8e19d856550bf62dff))
* **worker:** send an event's step id so the engine delivers it once ([#291](https://github.com/orcher-io/sdk-core/issues/291)) ([be67677](https://github.com/orcher-io/sdk-core/commit/be6767705514b160a506e65d847dee2f6331e3e8))
* **worker:** wait for eager tasks when a worker stops ([#283](https://github.com/orcher-io/sdk-core/issues/283)) ([cc2fce8](https://github.com/orcher-io/sdk-core/commit/cc2fce89ecbc1faf6f7cedf43f6d6b0985adfc53))

## [0.29.0](https://github.com/orcher-io/sdk-core/compare/v0.28.1...v0.29.0) (2026-12-26)


### ⚠ BREAKING CHANGES

* **worker:** WorkflowStatus is non_exhaustive; a match on it needs a wildcard arm.
* **client:** WorkflowStatus is non_exhaustive; a match on it needs a wildcard arm.

### Features

* **bench:** measure the worker stream as well as polls ([#267](https://github.com/orcher-io/sdk-core/issues/267)) ([9bd9e7c](https://github.com/orcher-io/sdk-core/commit/9bd9e7c212673a679104d94fc5c4671f1f1055d8))
* **capi:** hand core's log records to the language ([#274](https://github.com/orcher-io/sdk-core/issues/274)) ([d70c708](https://github.com/orcher-io/sdk-core/commit/d70c708ec3195351fa78d3817f025d4dd1ba6c56))
* **host:** refuse unencrypted payloads when the host asks ([#280](https://github.com/orcher-io/sdk-core/issues/280)) ([0c4e9fc](https://github.com/orcher-io/sdk-core/commit/0c4e9fc1d44704c6615c36ae624fb52f2c2b51d6))
* **worker:** tell a resumed worker session the work it holds ([#272](https://github.com/orcher-io/sdk-core/issues/272)) ([de2cc5f](https://github.com/orcher-io/sdk-core/commit/de2cc5f39b397c0dbdb66d121c79e521c009510a))


### Bug Fixes

* **capi:** load the Windows library without the Visual C++ runtime ([#275](https://github.com/orcher-io/sdk-core/issues/275)) ([9cd3d26](https://github.com/orcher-io/sdk-core/commit/9cd3d265122be5f55e63b41f93904949c71bdb55))
* **client:** read a run status this version doesn't know as Unknown ([#271](https://github.com/orcher-io/sdk-core/issues/271)) ([0667ddc](https://github.com/orcher-io/sdk-core/commit/0667ddc4cad8837098c5581c90e26cb8301d7828))
* **client:** treat a call cut before the engine answered as unavailable ([#279](https://github.com/orcher-io/sdk-core/issues/279)) ([882fae7](https://github.com/orcher-io/sdk-core/commit/882fae70b22d02d3a2c8419045975cd169f3cb16))
* **payload:** read payloads by the layers they carry ([#273](https://github.com/orcher-io/sdk-core/issues/273)) ([8cbd298](https://github.com/orcher-io/sdk-core/commit/8cbd298e22bc3fbcfe97d45b8099414b6356e031))
* **payload:** read what current engines send under sealed_only ([#282](https://github.com/orcher-io/sdk-core/issues/282)) ([f5c199d](https://github.com/orcher-io/sdk-core/commit/f5c199d11d8f78ac6ea2c2b200ff6a02e8a74ab3))
* **payload:** say where JSON could not be read, not what it read ([#277](https://github.com/orcher-io/sdk-core/issues/277)) ([e2b5aa2](https://github.com/orcher-io/sdk-core/commit/e2b5aa23f83694c24d8fa71c53b4bdf2867b813f))
* **worker:** grant the worker stream every free credit ([#268](https://github.com/orcher-io/sdk-core/issues/268)) ([6408bbf](https://github.com/orcher-io/sdk-core/commit/6408bbfe199caefc6cb36f2e9f7ab15933540d97))
* **worker:** pause a run whose completion the engine did not take ([#278](https://github.com/orcher-io/sdk-core/issues/278)) ([88ab057](https://github.com/orcher-io/sdk-core/commit/88ab0576bf741e0d1ea6ea09579851755fd934c7))


### Documentation

* link the Discord server ([#281](https://github.com/orcher-io/sdk-core/issues/281)) ([83a4285](https://github.com/orcher-io/sdk-core/commit/83a42850b2afa6e1fa4543cb852fe761420c37a3))

## [0.28.1](https://github.com/orcher-io/sdk-core/compare/v0.28.0...v0.28.1) (2026-12-23)


### Features

* **worker:** resume the worker session, hand back unstarted work and serve actors on it ([#265](https://github.com/orcher-io/sdk-core/issues/265)) ([7b8fe80](https://github.com/orcher-io/sdk-core/commit/7b8fe8039e18a048e52b1637efdc09d0b54a233f))

## [0.28.0](https://github.com/orcher-io/sdk-core/compare/v0.27.2...v0.28.0) (2026-12-23)


### ⚠ BREAKING CHANGES

* refuse to send API keys over unencrypted connections to other machines ([#259](https://github.com/orcher-io/sdk-core/issues/259))

### Features

* **worker:** send reports on the worker session while it is open ([#258](https://github.com/orcher-io/sdk-core/issues/258)) ([a5cd0ea](https://github.com/orcher-io/sdk-core/commit/a5cd0eab563c559c3ab063288d46799a9cd5fe2d))


### Bug Fixes

* refuse to send API keys over unencrypted connections to other machines ([#259](https://github.com/orcher-io/sdk-core/issues/259)) ([8ae0a12](https://github.com/orcher-io/sdk-core/commit/8ae0a12a9fe5b339ddd44942bf3f801d04eadd54))

## [0.27.2](https://github.com/orcher-io/sdk-core/compare/v0.27.1...v0.27.2) (2026-12-23)


### Features

* **actor:** name the namespace on every actor call ([#256](https://github.com/orcher-io/sdk-core/issues/256)) ([1c39ddc](https://github.com/orcher-io/sdk-core/commit/1c39ddc0bbcd52df0637c4a3907611f94c209251))
* add a C interface for language SDKs that load core as a library ([#248](https://github.com/orcher-io/sdk-core/issues/248)) ([b2b9480](https://github.com/orcher-io/sdk-core/commit/b2b9480c578ce0b1b7eb84ffb2f1fc969926c518))
* **capi:** export JNI functions for the Java SDK ([#255](https://github.com/orcher-io/sdk-core/issues/255)) ([c4a6846](https://github.com/orcher-io/sdk-core/commit/c4a6846bd84b27f1a2b14c4da762c9618217e093))
* take runs that move to this release, and refuse those the code does not replay ([#245](https://github.com/orcher-io/sdk-core/issues/245)) ([073dd09](https://github.com/orcher-io/sdk-core/commit/073dd09e5257621c2bb499aa5674474ec53843b3))
* **worker:** take work from a worker session stream, with polling kept ([#247](https://github.com/orcher-io/sdk-core/issues/247)) ([d7f1b54](https://github.com/orcher-io/sdk-core/commit/d7f1b541193fd3b6e5336f98720dfee93cd87e2b))


### Bug Fixes

* **actor:** end the actor registration when a worker stops ([#254](https://github.com/orcher-io/sdk-core/issues/254)) ([9ffde79](https://github.com/orcher-io/sdk-core/commit/9ffde79df5e9fad7a2254e37e64ea21511596665))
* end children as their failure type says, and keep events and cancellations from being lost to a crash ([#251](https://github.com/orcher-io/sdk-core/issues/251)) ([7c536b1](https://github.com/orcher-io/sdk-core/commit/7c536b1126ad2b12f52273f95cc2528e3796dd23))
* keep held runs with nothing new to issue, and report a missing workflow as not found ([#249](https://github.com/orcher-io/sdk-core/issues/249)) ([23c8720](https://github.com/orcher-io/sdk-core/commit/23c872031a83cd5a8aea8ed953051635d8a90444))
* keep two workflows' sessions with the same id apart ([#252](https://github.com/orcher-io/sdk-core/issues/252)) ([cdb0035](https://github.com/orcher-io/sdk-core/commit/cdb00358653bef9ef4b9f98fb1e5f22d4ff618b3))
* **worker:** hand a task the headers its workflow scheduled it with ([#250](https://github.com/orcher-io/sdk-core/issues/250)) ([c08bb92](https://github.com/orcher-io/sdk-core/commit/c08bb9274adfbb161042085d8b9d99376590ae9a))

## [0.27.1](https://github.com/orcher-io/sdk-core/compare/v0.27.0...v0.27.1) (2026-12-22)


### Features

* let a running task or actor operation write to its streams ([#243](https://github.com/orcher-io/sdk-core/issues/243)) ([54ee656](https://github.com/orcher-io/sdk-core/commit/54ee65662a947d30dcfb075aa9dc60370f043cf9))
* move to orcher-proto 0.32: task usage with its currency, and stream reads ([#242](https://github.com/orcher-io/sdk-core/issues/242)) ([27e81dd](https://github.com/orcher-io/sdk-core/commit/27e81dd355fedfd7de9e1de0da0c7bfa9b0565c0))

## [0.27.0](https://github.com/orcher-io/sdk-core/compare/v0.26.0...v0.27.0) (2026-12-21)


### ⚠ BREAKING CHANGES

* **protocol:** make the protocol structs and enums non-exhaustive ([#234](https://github.com/orcher-io/sdk-core/issues/234))

### Features

* **bench:** raise a sustained load step by step, and read latencies from every database ([#237](https://github.com/orcher-io/sdk-core/issues/237)) ([fc82051](https://github.com/orcher-io/sdk-core/commit/fc820511c14d3eda85324218abd8c588c5537879))
* carry a task's rate limit to the worker and report its use ([#241](https://github.com/orcher-io/sdk-core/issues/241)) ([ae74bbe](https://github.com/orcher-io/sdk-core/commit/ae74bbe0d6ab9ee6e66e549d909e2844722204f5))
* fairness key and weight on starts and child workflows ([#228](https://github.com/orcher-io/sdk-core/issues/228)) ([061c894](https://github.com/orcher-io/sdk-core/commit/061c894361dbeb4e1ee017d1b645acbc4bd3bddb))
* give live-run places in turns, and poll only for held runs while every place is taken ([#236](https://github.com/orcher-io/sdk-core/issues/236)) ([bd5598a](https://github.com/orcher-io/sdk-core/commit/bd5598a6ea325d9d3384848d4f1e9f97c48d38b5))
* **protocol:** make the protocol structs and enums non-exhaustive ([#234](https://github.com/orcher-io/sdk-core/issues/234)) ([9a02083](https://github.com/orcher-io/sdk-core/commit/9a0208343b0d5014a254de1293ce98207da687b6))
* tell the engine a driver's poller renews its claims ([#240](https://github.com/orcher-io/sdk-core/issues/240)) ([7ae7810](https://github.com/orcher-io/sdk-core/commit/7ae7810baa6f8c46cb9efaa915180f0248ca73e3))


### Bug Fixes

* retry hand-backs made while the worker runs ([#239](https://github.com/orcher-io/sdk-core/issues/239)) ([aa6b9a3](https://github.com/orcher-io/sdk-core/commit/aa6b9a39e3cc8d4eb5fbdbb0de2929ed5502f99c))

## [0.26.0](https://github.com/orcher-io/sdk-core/compare/v0.25.2...v0.26.0) (2026-12-20)


### Features

* priority on workflow starts, child workflows and actor invokes ([#225](https://github.com/orcher-io/sdk-core/issues/225)) ([0717813](https://github.com/orcher-io/sdk-core/commit/0717813b7065e78b20dc2604de3bff492b9cb58e))
* **worker:** stop claiming new work while the worker is under pressure ([#227](https://github.com/orcher-io/sdk-core/issues/227)) ([d7992d4](https://github.com/orcher-io/sdk-core/commit/d7992d4f73e8cbbb9fadde3dcae6087c5b68e4b2))


### Chores

* release 0.26.0 ([#231](https://github.com/orcher-io/sdk-core/issues/231)) ([d3e17b2](https://github.com/orcher-io/sdk-core/commit/d3e17b2822ebd0dd8030121113ac76b6bc686a45))

## [0.25.2](https://github.com/orcher-io/sdk-core/compare/v0.25.1...v0.25.2) (2026-12-20)


### Features

* offer free task slots for eager tasks on a workflow completion ([#220](https://github.com/orcher-io/sdk-core/issues/220)) ([8c58253](https://github.com/orcher-io/sdk-core/commit/8c58253d7f5125891cb80deaee1f8418d623fb70))
* **worker:** let the kernel decide which live runs an SDK holds ([#223](https://github.com/orcher-io/sdk-core/issues/223)) ([7411826](https://github.com/orcher-io/sdk-core/commit/7411826c86014207ad4e7537b7b08578c5e69b48))
* **worker:** say why a non-deterministic activation is handed back ([#221](https://github.com/orcher-io/sdk-core/issues/221)) ([ae4ae16](https://github.com/orcher-io/sdk-core/commit/ae4ae16eff092214b894d5743f01c094451f838b))


### Bug Fixes

* **worker:** keep a held run's journal when the history store is full ([#222](https://github.com/orcher-io/sdk-core/issues/222)) ([2cfdb8a](https://github.com/orcher-io/sdk-core/commit/2cfdb8a7b319d7345c2ea16198ce572c712d9cfc))

## [0.25.1](https://github.com/orcher-io/sdk-core/compare/v0.25.0...v0.25.1) (2026-12-19)


### Features

* **worker:** answer verify activations with replay verdicts ([#218](https://github.com/orcher-io/sdk-core/issues/218)) ([bca7fa0](https://github.com/orcher-io/sdk-core/commit/bca7fa044553ed7c1eadbb1e8ed41b5adca24ee8))


### Performance

* **worker:** read only what a held run's journal added ([#216](https://github.com/orcher-io/sdk-core/issues/216)) ([582ceec](https://github.com/orcher-io/sdk-core/commit/582ceecc107503f065546e7fb86d73e05aae51c9))
* **worker:** stop copying a run's history on every activation ([#219](https://github.com/orcher-io/sdk-core/issues/219)) ([e5d2ee5](https://github.com/orcher-io/sdk-core/commit/e5d2ee5060577da8f212b32a90d47cad0d65448b))

## [0.25.0](https://github.com/orcher-io/sdk-core/compare/v0.24.0...v0.25.0) (2026-12-19)


### Features

* answer patched() by recorded patches and steps, and record new markers ([#208](https://github.com/orcher-io/sdk-core/issues/208)) ([b8d431f](https://github.com/orcher-io/sdk-core/commit/b8d431f4ea177e5092f5931581be0254e81689d8))
* **worker:** live runs: continue a run the language SDK holds ([#211](https://github.com/orcher-io/sdk-core/issues/211)) ([dab9d63](https://github.com/orcher-io/sdk-core/commit/dab9d63074b3caab8b506d5532f733b11623567f))


### Documentation

* propose live runs, keeping a workflow's state between activations ([#209](https://github.com/orcher-io/sdk-core/issues/209)) ([62a9741](https://github.com/orcher-io/sdk-core/commit/62a97419fcc963597467cfa557814bd08342643c))

## [0.24.0](https://github.com/orcher-io/sdk-core/compare/v0.23.6...v0.24.0) (2026-12-19)


### Features

* **bench:** measure throughput scaling across worker processes ([#201](https://github.com/orcher-io/sdk-core/issues/201)) ([6587dac](https://github.com/orcher-io/sdk-core/commit/6587dac2003d80b751e5b91efd15378dcb2307ec)), closes [#108](https://github.com/orcher-io/sdk-core/issues/108)
* carry a task's priority to the engine, and start a batch's higher-priority tasks first ([#202](https://github.com/orcher-io/sdk-core/issues/202)) ([724515a](https://github.com/orcher-io/sdk-core/commit/724515ab8478b23b9379712074c7ee2b42585757)), closes [#40](https://github.com/orcher-io/sdk-core/issues/40)
* tell whether a recorded activation carries its run's whole journal ([#204](https://github.com/orcher-io/sdk-core/issues/204)) ([3f0ab4a](https://github.com/orcher-io/sdk-core/commit/3f0ab4afa56c3ef7f9eb580c8cbefc2085fdfdad))


### Documentation

* propose workflow versioning with release checks and patches ([#203](https://github.com/orcher-io/sdk-core/issues/203)) ([525c51d](https://github.com/orcher-io/sdk-core/commit/525c51df7f48ce81d74baacb8e3e473d8a92463b))


### Chores

* release 0.24.0 ([#206](https://github.com/orcher-io/sdk-core/issues/206)) ([cf153f6](https://github.com/orcher-io/sdk-core/commit/cf153f6c9738e469e8e053a5c19492c33eadacbd))

## [0.23.6](https://github.com/orcher-io/sdk-core/compare/v0.23.5...v0.23.6) (2026-12-18)


### Features

* name the operation making an actor state write ([#195](https://github.com/orcher-io/sdk-core/issues/195)) ([1ecd4ca](https://github.com/orcher-io/sdk-core/commit/1ecd4cad54721b2bd19ae4c9671e250f99288dc7))
* read a run's task attempts, and judge heartbeats sent from task code ([#197](https://github.com/orcher-io/sdk-core/issues/197)) ([8de897b](https://github.com/orcher-io/sdk-core/commit/8de897bb5fd28b1dfc846d2cd007502369d5900a)), closes [#156](https://github.com/orcher-io/sdk-core/issues/156)
* send each inline step's result as soon as it finishes ([#200](https://github.com/orcher-io/sdk-core/issues/200)) ([9a1ddd0](https://github.com/orcher-io/sdk-core/commit/9a1ddd0ea442747669fb467dbd1e1f0ef633f089))
* **verify:** judge the long-activation and task-added-on-replay scenarios ([#198](https://github.com/orcher-io/sdk-core/issues/198)) ([26d4546](https://github.com/orcher-io/sdk-core/commit/26d454676da9bb1fe58080738ab883172b809189))


### Documentation

* **verify:** the SDKs run the contract scenarios through orcher-verify ([#199](https://github.com/orcher-io/sdk-core/issues/199)) ([e46dcf0](https://github.com/orcher-io/sdk-core/commit/e46dcf0042d34d59fb08e695bda853ba4ee8dc86))

## [0.23.5](https://github.com/orcher-io/sdk-core/compare/v0.23.4...v0.23.5) (2026-12-10)


### Features

* count actor operations in the shared work budget ([#181](https://github.com/orcher-io/sdk-core/issues/181)) ([db38872](https://github.com/orcher-io/sdk-core/commit/db38872ffc059f3feeb4298260ada315f96f9f6a))


### Bug Fixes

* **bench:** measure a settled idle worker and report start-up apart ([#185](https://github.com/orcher-io/sdk-core/issues/185)) ([c6299a1](https://github.com/orcher-io/sdk-core/commit/c6299a1eb10a8e2cacd8b5ad524c97933699d1f4)), closes [#184](https://github.com/orcher-io/sdk-core/issues/184)
* renew the claim of each activation while the SDK runs it ([#189](https://github.com/orcher-io/sdk-core/issues/189)) ([42861fc](https://github.com/orcher-io/sdk-core/commit/42861fccc8ab85d97dc408ffb85dac28b1281abe))

## [0.23.4](https://github.com/orcher-io/sdk-core/compare/v0.23.3...v0.23.4) (2026-11-29)


### Features

* let the workflow and task drivers share one work budget ([#179](https://github.com/orcher-io/sdk-core/issues/179)) ([5c03eba](https://github.com/orcher-io/sdk-core/commit/5c03ebab32c8e071a612f8ba2b18113c08af4547))


### Bug Fixes

* compare a call answered from history with the step the journal recorded ([#183](https://github.com/orcher-io/sdk-core/issues/183)) ([3aff3b3](https://github.com/orcher-io/sdk-core/commit/3aff3b387d118d5543fea00b7d078b8686dd0405))

## [0.23.3](https://github.com/orcher-io/sdk-core/compare/v0.23.2...v0.23.3) (2026-11-22)


### Features

* apply a payload codec to everything sent to the engine ([#175](https://github.com/orcher-io/sdk-core/issues/175)) ([b626ea7](https://github.com/orcher-io/sdk-core/commit/b626ea7fe34e905583485d81766eda2f8ad6407f))


### Bug Fixes

* keep HostConfig unwind-safe now that it holds a payload seal ([#178](https://github.com/orcher-io/sdk-core/issues/178)) ([cf44855](https://github.com/orcher-io/sdk-core/commit/cf4485583f4e33f44a7ed447e92a6cc44c4fb6e9))

## [0.23.2](https://github.com/orcher-io/sdk-core/compare/v0.23.1...v0.23.2) (2026-11-18)


### Features

* tell a run's code and logs the workflow id its users know it by ([#172](https://github.com/orcher-io/sdk-core/issues/172)) ([d4d34a4](https://github.com/orcher-io/sdk-core/commit/d4d34a448efb35459bdd0ec3416dd9714d920e43))

## [0.23.1](https://github.com/orcher-io/sdk-core/compare/v0.23.0...v0.23.1) (2026-11-13)


### Features

* **bench:** a nightly regression gate on per-activation counts ([#170](https://github.com/orcher-io/sdk-core/issues/170)) ([57c305a](https://github.com/orcher-io/sdk-core/commit/57c305a3e2a4ef25249362a05d2f0b5dbf65d54d))
* **bench:** measure the Python and TypeScript SDKs' workers ([#171](https://github.com/orcher-io/sdk-core/issues/171)) ([2be2d77](https://github.com/orcher-io/sdk-core/commit/2be2d77301701baafc380fdfae4fa59bd600e697))
* **bench:** pass engine settings to measure one ([#166](https://github.com/orcher-io/sdk-core/issues/166)) ([af23bf3](https://github.com/orcher-io/sdk-core/commit/af23bf3f95ce4ffe71bcd04600c4dedbfe5017fe))
* mark the outcomes a run observed before as replaying ([#169](https://github.com/orcher-io/sdk-core/issues/169)) ([eaae88e](https://github.com/orcher-io/sdk-core/commit/eaae88e3fb71433f938291b199dc8b118b7e0c61))
* **verify:** compare vectors across payload encodings ([#160](https://github.com/orcher-io/sdk-core/issues/160)) ([4f87ee8](https://github.com/orcher-io/sdk-core/commit/4f87ee8a09310c578e11165500184bb7029a39eb))


### Bug Fixes

* a call carries one argument value ([#161](https://github.com/orcher-io/sdk-core/issues/161)) ([13599e1](https://github.com/orcher-io/sdk-core/commit/13599e19c9b37a00a898d1107cfeaec765bc9dbc))
* **bench:** read batch polls, and measure runs across worker processes ([#164](https://github.com/orcher-io/sdk-core/issues/164)) ([cebc6ce](https://github.com/orcher-io/sdk-core/commit/cebc6ce11d74f848c569d7c8a5475d6a77ca3b02))
* enforce elapsed bounds for event scenarios ([#158](https://github.com/orcher-io/sdk-core/issues/158)) ([c64e019](https://github.com/orcher-io/sdk-core/commit/c64e0199b2f8c5f1acd3ffc76c1af43b2cfc334e))


### Changes

* **verify:** send an actor operation's input as it is ([#163](https://github.com/orcher-io/sdk-core/issues/163)) ([bf217f7](https://github.com/orcher-io/sdk-core/commit/bf217f78563ae38fd04898caf49f4062294f701d))


### Documentation

* cite engine releases, not engine issue numbers ([#167](https://github.com/orcher-io/sdk-core/issues/167)) ([4111ec5](https://github.com/orcher-io/sdk-core/commit/4111ec5abec25c983d84fc4bcdefe243836608ab))
* the banner follows the GitHub theme, not the computer's ([#165](https://github.com/orcher-io/sdk-core/issues/165)) ([63c2da6](https://github.com/orcher-io/sdk-core/commit/63c2da6dbbdfc7544ee469537762941358c82b45))

## [0.23.0](https://github.com/orcher-io/sdk-core/compare/v0.22.2...v0.23.0) (2026-11-01)


### ⚠ BREAKING CHANGES

* orcher_sdk_core::proto is gone; depend on orcher-proto directly. Host::next_activation, complete_activation, next_task, heartbeat, complete_task, next_actor_operation and complete_actor_operation are on Host::encoded with encoded messages. StateScope::of is replaced by StateScope::new, and kernel::step_ids::step_id by mapping a call to a StepKind for kernel::step_ids::id_for. See UPGRADING.md.

### Changes

* take the last generated protocol types out of the public API ([#155](https://github.com/orcher-io/sdk-core/issues/155)) ([c7ba62e](https://github.com/orcher-io/sdk-core/commit/c7ba62e5482e1ead94e445e6e7c324519279b1c3)), closes [#31](https://github.com/orcher-io/sdk-core/issues/31)

## [0.22.2](https://github.com/orcher-io/sdk-core/compare/v0.22.1...v0.22.2) (2026-10-31)


### Features

* **verify:** replay vectors and a runner for any language runtime ([#146](https://github.com/orcher-io/sdk-core/issues/146)) ([8919833](https://github.com/orcher-io/sdk-core/commit/89198335568f0e1250362021e2d1de7afcef3215))
* **verify:** run the contract scenarios against any worker ([#148](https://github.com/orcher-io/sdk-core/issues/148)) ([#151](https://github.com/orcher-io/sdk-core/issues/151)) ([23ab9a1](https://github.com/orcher-io/sdk-core/commit/23ab9a158a071ebab82f32199d4c22a8cba8fbc2))

## [0.22.1](https://github.com/orcher-io/sdk-core/compare/v0.22.0...v0.22.1) (2026-10-31)


### Features

* **bench:** set the engine's log level for a run ([#144](https://github.com/orcher-io/sdk-core/issues/144)) ([a988d81](https://github.com/orcher-io/sdk-core/commit/a988d8127f109807109161c314080b5e8426d0e1))
* **bench:** sustained throughput and latency scenarios ([#142](https://github.com/orcher-io/sdk-core/issues/142)) ([4640164](https://github.com/orcher-io/sdk-core/commit/464016464b8d5c6c7e75676b7ab9be89ca3f9dbf))
* keep run journals between activations ([#145](https://github.com/orcher-io/sdk-core/issues/145)) ([07d8424](https://github.com/orcher-io/sdk-core/commit/07d8424b9c282542034124bbb1075840999c214c))


### Bug Fixes

* keep the run journal store behind the wire ([#147](https://github.com/orcher-io/sdk-core/issues/147)) ([b5f6432](https://github.com/orcher-io/sdk-core/commit/b5f6432454ed2ba034f09252193ad0f3dedad4ce))

## [0.22.0](https://github.com/orcher-io/sdk-core/compare/v0.21.0...v0.22.0) (2026-10-24)


### Features

* report step-id schemes and assign the kernel's ids to runs bound to it ([#138](https://github.com/orcher-io/sdk-core/issues/138)) ([2096c74](https://github.com/orcher-io/sdk-core/commit/2096c74727fb1a5074ab167f624a03a9cfd1d4a1))


### Chores

* release 0.22.0 ([37fc290](https://github.com/orcher-io/sdk-core/commit/37fc290e8a045aed7ad4ee7b9adacb29a72c6965))

## [0.21.0](https://github.com/orcher-io/sdk-core/compare/v0.20.1...v0.21.0) (2026-10-24)


### Features

* answer client calls as encoded client protocol messages ([#136](https://github.com/orcher-io/sdk-core/issues/136)) ([5e14156](https://github.com/orcher-io/sdk-core/commit/5e141562319de0c2495a57ca6a9fb045bc438a76))

## [0.20.1](https://github.com/orcher-io/sdk-core/compare/v0.20.0...v0.20.1) (2026-10-23)


### Bug Fixes

* honour the workflow client's timeout on every call ([#134](https://github.com/orcher-io/sdk-core/issues/134)) ([1706708](https://github.com/orcher-io/sdk-core/commit/17067080f519f249fef300f187bd99a9a5b12858))

## [0.20.0](https://github.com/orcher-io/sdk-core/compare/v0.19.0...v0.20.0) (2026-10-22)


### ⚠ BREAKING CHANGES

* narrow core's protocol re-export to the kernel and host protocols ([#132](https://github.com/orcher-io/sdk-core/issues/132))
* start workflows and manage namespaces with core's own types ([#131](https://github.com/orcher-io/sdk-core/issues/131))
* connect clients and workers with core's own options ([#130](https://github.com/orcher-io/sdk-core/issues/130))
* report refused calls with core's own status ([#129](https://github.com/orcher-io/sdk-core/issues/129))
* drivers, pollers, the state module, the request types and the old module paths are no longer public; use orcher_sdk_core::Host, the kernel and the clients. kernel::check_activation replaces
* orcher-sdk-host is no longer published; depend on orcher-sdk-core and use orcher_sdk_core::Host instead.

### Features

* give language bindings the host's work as encoded messages ([#128](https://github.com/orcher-io/sdk-core/issues/128)) ([e21ab77](https://github.com/orcher-io/sdk-core/commit/e21ab7702b03e7fdc3c3f9702627466001751f00))


### Bug Fixes

* report a worker's load in its heartbeat ([#125](https://github.com/orcher-io/sdk-core/issues/125)) ([481242c](https://github.com/orcher-io/sdk-core/commit/481242cdb4a04adb959f8d5f2539f69fe8700ff8))


### Changes

* connect clients and workers with core's own options ([#130](https://github.com/orcher-io/sdk-core/issues/130)) ([672a0fd](https://github.com/orcher-io/sdk-core/commit/672a0fdd51132914c890b1dd5fa0a4c0c8f1b2ad))
* convert to and from the wire in one module ([#127](https://github.com/orcher-io/sdk-core/issues/127)) ([e7f8023](https://github.com/orcher-io/sdk-core/commit/e7f802399d0985f634f2aec588df6270d55d7fde))
* make the worker machinery private to core ([#126](https://github.com/orcher-io/sdk-core/issues/126)) ([da5fff0](https://github.com/orcher-io/sdk-core/commit/da5fff0966dfce352497adf2e6e6122a116ddcf7))
* narrow core's protocol re-export to the kernel and host protocols ([#132](https://github.com/orcher-io/sdk-core/issues/132)) ([a9dbf31](https://github.com/orcher-io/sdk-core/commit/a9dbf315077d3725a54590c1a86ac665ffb293f5))
* report refused calls with core's own status ([#129](https://github.com/orcher-io/sdk-core/issues/129)) ([99a71d5](https://github.com/orcher-io/sdk-core/commit/99a71d58dbbbb660ef39be690b2fd62bbbb041a5))
* run the worker host from core ([#123](https://github.com/orcher-io/sdk-core/issues/123)) ([d9edc5f](https://github.com/orcher-io/sdk-core/commit/d9edc5fd92f4ea37275fb7770245f77f5a19d1a6))
* start workflows and manage namespaces with core's own types ([#131](https://github.com/orcher-io/sdk-core/issues/131)) ([37a989d](https://github.com/orcher-io/sdk-core/commit/37a989d70b0a86ea7145464d5b20838a49867b02))


### Documentation

* add an upgrade guide for 0.20 and bring the README up to date ([#133](https://github.com/orcher-io/sdk-core/issues/133)) ([d3a74a3](https://github.com/orcher-io/sdk-core/commit/d3a74a30f76e571dd5d0d0e68149f5f736559056))

## [0.19.0](https://github.com/orcher-io/sdk-core/compare/v0.18.0...v0.19.0) (2026-10-21)


### Features

* ask for as many items as there is room for in one poll ([#119](https://github.com/orcher-io/sdk-core/issues/119)) ([1518df2](https://github.com/orcher-io/sdk-core/commit/1518df2b6ceb1fa35b5f6c34769d0c7ac2addbca))
* poll only with room to run what the poll brings ([#117](https://github.com/orcher-io/sdk-core/issues/117)) ([a15bf63](https://github.com/orcher-io/sdk-core/commit/a15bf63c2ae28d34933677468ddcee47abad0eb7))
* send the heartbeats of tasks due together in one call ([#120](https://github.com/orcher-io/sdk-core/issues/120)) ([1746177](https://github.com/orcher-io/sdk-core/commit/17461778332645b0fe04748ad6294e569bce40c2))


### Documentation

* say a move to a newer orcher-proto is a minor release ([#121](https://github.com/orcher-io/sdk-core/issues/121)) ([59476e9](https://github.com/orcher-io/sdk-core/commit/59476e9407b400ad193bd856ab5f1c949a0b177f))

## [0.18.0](https://github.com/orcher-io/sdk-core/compare/v0.17.1...v0.18.0) (2026-10-20)


### ⚠ BREAKING CHANGES

* the driver and poller configurations gain a wire field (the worker's WireMetrics; each has its own by default), connect_channel takes the metrics to record into and returns a WireChannel, and the clients built on a worker's channels are generic over WireChannel instead of Channel.

### Features

* count the work a worker hands its language and reports back ([#116](https://github.com/orcher-io/sdk-core/issues/116)) ([24aa6a2](https://github.com/orcher-io/sdk-core/commit/24aa6a2b85816ea5ecb93f9659ae87f89118e91c))
* measure a worker's calls to the engine on the wire ([#115](https://github.com/orcher-io/sdk-core/issues/115)) ([5f045e5](https://github.com/orcher-io/sdk-core/commit/5f045e5d9f861905d1a3b017982d439f63395f37))
* scale each driver's pollers with the work their polls bring ([#113](https://github.com/orcher-io/sdk-core/issues/113)) ([a2d9c5a](https://github.com/orcher-io/sdk-core/commit/a2d9c5afa7acafcee2b200cb61b5c7bde074cda1)), closes [#34](https://github.com/orcher-io/sdk-core/issues/34)

## [0.17.1](https://github.com/orcher-io/sdk-core/compare/v0.17.0...v0.17.1) (2026-10-19)


### Features

* carry a workflow failure's non-retryable mark to the engine ([#103](https://github.com/orcher-io/sdk-core/issues/103)) ([84f189c](https://github.com/orcher-io/sdk-core/commit/84f189c7501660960c4f2adc9b9c8bd6aa96224d)), closes [#102](https://github.com/orcher-io/sdk-core/issues/102)
* hold a failing activation that left a recorded step behind ([#104](https://github.com/orcher-io/sdk-core/issues/104)) ([71ac27d](https://github.com/orcher-io/sdk-core/commit/71ac27d51dcbd5b21b56083971ac3b4775266f5d))

## [0.17.0](https://github.com/orcher-io/sdk-core/compare/v0.16.0...v0.17.0) (2026-10-18)


### ⚠ BREAKING CHANGES

* ExecutionRequest.continue_as_new is now restart_fresh, the name ExecutionResult already uses for a restart. It is still always false from ExecutionRequest::new; a request serialized without it reads as false.

### Bug Fixes

* name ExecutionRequest's restart flag restart_fresh ([#101](https://github.com/orcher-io/sdk-core/issues/101)) ([b9ea22d](https://github.com/orcher-io/sdk-core/commit/b9ea22dd3d0b9e3d514fe86225dae772c36b04d1))


### Documentation

* name orcher-proto 0.9 in the 0.16.0 changelog ([#99](https://github.com/orcher-io/sdk-core/issues/99)) ([31b9c91](https://github.com/orcher-io/sdk-core/commit/31b9c910dad4ea610c39416c3d1287c5cbafce0f))

## [0.16.0](https://github.com/orcher-io/sdk-core/compare/v0.15.1...v0.16.0) (2026-10-17)


### ⚠ BREAKING CHANGES

* builds on orcher-proto 0.9, whose Resolution gains sequence (0.8) and whose kernel RestartFresh gains retry_policy (0.9); an SDK depending on orcher-proto directly must move to 0.9 in the same change.
* StartChildWorkflowCommand and RestartFreshCommand gain retry_policy (a new WorkflowRetryPolicy). Both now implement Default, as does OrphanPolicy (Cancel), so build them with ..Default::default().

### Features

* let every bridge command be built with room for new fields ([#98](https://github.com/orcher-io/sdk-core/issues/98)) ([7c60de9](https://github.com/orcher-io/sdk-core/commit/7c60de90c3e1d7b97a976005b4ff10c6f77b57de)), closes [#97](https://github.com/orcher-io/sdk-core/issues/97)
* number each resolution in the order the run observes it ([#92](https://github.com/orcher-io/sdk-core/issues/92)) ([c2d239e](https://github.com/orcher-io/sdk-core/commit/c2d239e955dbe8c5e15d593d6092e19241e1a927))


### Bug Fixes

* build proto messages with room for new fields and send child retry policies ([#95](https://github.com/orcher-io/sdk-core/issues/95)) ([79c4025](https://github.com/orcher-io/sdk-core/commit/79c4025ecb2dab4866eb115a831f172a85d2f5d6))

## [0.15.1](https://github.com/orcher-io/sdk-core/compare/v0.15.0...v0.15.1) (2026-10-15)


### Bug Fixes

* settle a cancelled step as cancelled ([#88](https://github.com/orcher-io/sdk-core/issues/88)) ([6771e49](https://github.com/orcher-io/sdk-core/commit/6771e49c100b0c8c2d032a08a9bab552e3e07859)), closes [#87](https://github.com/orcher-io/sdk-core/issues/87)

## [0.15.0](https://github.com/orcher-io/sdk-core/compare/v0.14.1...v0.15.0) (2026-10-14)


### ⚠ BREAKING CHANGES

* builds on orcher-proto 0.7 (RestartFresh gains execution_timeout); an SDK depending on orcher-proto directly must move to 0.7 in the same change. DEFAULT_RETRY_ATTEMPTS is removed: attempts have no default, 0 is unlimited.

### Bug Fixes

* carry a kernel answer to the engine without losing what the SDK said ([#85](https://github.com/orcher-io/sdk-core/issues/85)) ([7283ed5](https://github.com/orcher-io/sdk-core/commit/7283ed56c82227e2f1e2254e887a0a01a4a4f764))

## [0.14.1](https://github.com/orcher-io/sdk-core/compare/v0.14.0...v0.14.1) (2026-10-14)


### Features

* let a worker set its poll counts and heartbeat interval through the host ([#83](https://github.com/orcher-io/sdk-core/issues/83)) ([ba0ad50](https://github.com/orcher-io/sdk-core/commit/ba0ad5018aabe9059cbec533a76c00609518e0a5))

## [0.14.0](https://github.com/orcher-io/sdk-core/compare/v0.13.1...v0.14.0) (2026-10-13)


### ⚠ BREAKING CHANGES

* builds on orcher-proto 0.6, whose Resolution gains the ChildStarted variant; an SDK depending on orcher-proto directly must move to 0.6 in the same change.

### Features

* resolve a child the run started before it settles ([#81](https://github.com/orcher-io/sdk-core/issues/81)) ([89807c4](https://github.com/orcher-io/sdk-core/commit/89807c433eb25f1996d21e7a2317a9d5580c843c))

## [0.13.1](https://github.com/orcher-io/sdk-core/compare/v0.13.0...v0.13.1) (2026-10-13)


### Features

* drain the worker host on shutdown ([#73](https://github.com/orcher-io/sdk-core/issues/73)) ([bf5b10e](https://github.com/orcher-io/sdk-core/commit/bf5b10ee63b582c31febcad4c74f144c60980dc4))
* run actors in the host ([#71](https://github.com/orcher-io/sdk-core/issues/71)) ([8cb086f](https://github.com/orcher-io/sdk-core/commit/8cb086f21ce2a75dbe8934987f3b4c3ccb14a762))


### Bug Fixes

* count steps sent again as reached in a kernel answer ([#78](https://github.com/orcher-io/sdk-core/issues/78)) ([45a827e](https://github.com/orcher-io/sdk-core/commit/45a827eb795bca0286c5dfa6de73fd6341f78808))

## [0.13.0](https://github.com/orcher-io/sdk-core/compare/v0.12.0...v0.13.0) (2026-10-13)


### ⚠ BREAKING CHANGES

* the proto types sdk-core uses and re-exports are now orcher-proto 0.5's. An SDK that also depends on orcher-proto directly must move to 0.5 in the same change. sdk-rust, sdk-py and sdk-ts all compile unchanged with orcher-sdk-core 0.13 and orcher-proto 0.5, with one orcher-proto in each build.
* the proto types sdk-core uses and re-exports are now orcher-proto 0.5's. An SDK that also depends on orcher-proto directly must move to 0.5 in the same change. sdk-rust, sdk-py and sdk-ts all compile unchanged with orcher-sdk-core 0.13 and orcher-proto 0.5, with one orcher-proto in each build.

### Features

* build on orcher-proto 0.5 ([#67](https://github.com/orcher-io/sdk-core/issues/67)) ([aecb919](https://github.com/orcher-io/sdk-core/commit/aecb919c95fbfcc372f3b2c32c5d769aa51526ed))
* hand tasks to the language by pull ([#65](https://github.com/orcher-io/sdk-core/issues/65)) ([27cc6c8](https://github.com/orcher-io/sdk-core/commit/27cc6c8dc9cced11542307dccab160b62fcb6d65))
* hand workflow activations to the language through the kernel protocol ([#68](https://github.com/orcher-io/sdk-core/issues/68)) ([ea774e6](https://github.com/orcher-io/sdk-core/commit/ea774e6841ad5c1a32c7fcb0d50276939a790dd1))
* run worker sessions in the host ([#70](https://github.com/orcher-io/sdk-core/issues/70)) ([f077e95](https://github.com/orcher-io/sdk-core/commit/f077e95f795b9ba72be3e41af71ca446d92e8891))


### Bug Fixes

* stop a session queue's poller when its last session ends ([#69](https://github.com/orcher-io/sdk-core/issues/69)) ([b9d3d9f](https://github.com/orcher-io/sdk-core/commit/b9d3d9f6aa26ec8072097b930449b75a618ab316))

## [0.12.0](https://github.com/orcher-io/sdk-core/compare/v0.11.0...v0.12.0) (2026-10-12)


### ⚠ BREAKING CHANGES

* the proto types sdk-core uses and re-exports are now orcher-proto 0.4's. An SDK that also depends on orcher-proto directly must move to 0.4 in the same change. sdk-rust, sdk-py and sdk-ts all compile unchanged with orcher-sdk-core 0.12 and orcher-proto 0.4, with one orcher-proto in each build.

### Features

* add the worker host crate with its configuration and lifecycle ([#64](https://github.com/orcher-io/sdk-core/issues/64)) ([f5de4ff](https://github.com/orcher-io/sdk-core/commit/f5de4ff08d7fc5940ed593e8d7838f9bd866e7a8))
* build on orcher-proto 0.4 ([#63](https://github.com/orcher-io/sdk-core/issues/63)) ([2887950](https://github.com/orcher-io/sdk-core/commit/2887950bb5e08a42ae0624a5d6568979e8f7902e))
* define the kernel's step-id scheme for new runs ([#59](https://github.com/orcher-io/sdk-core/issues/59)) ([a6765a4](https://github.com/orcher-io/sdk-core/commit/a6765a462d6ea64ef44bb3f2a5e7aa8fc4c4cc08))
* give every core error a machine-readable code ([#61](https://github.com/orcher-io/sdk-core/issues/61)) ([1e9256b](https://github.com/orcher-io/sdk-core/commit/1e9256b6294307b643c685873c90f8fdacded12b))
* give runs one deterministic random source in the kernel ([#60](https://github.com/orcher-io/sdk-core/issues/60)) ([6efd63d](https://github.com/orcher-io/sdk-core/commit/6efd63dc653e90aeaf43286f57459b24467bdfcb))
* resolve an activation's history in the kernel ([#54](https://github.com/orcher-io/sdk-core/issues/54)) ([3c9a34a](https://github.com/orcher-io/sdk-core/commit/3c9a34a299e8af0bd6c880dc57b03a2df7e5ef41))
* say what differed in a determinism violation ([#58](https://github.com/orcher-io/sdk-core/issues/58)) ([70bda76](https://github.com/orcher-io/sdk-core/commit/70bda76fe11d1ed454beb43a05b56764005c4f8a))


### Bug Fixes

* catch reordered steps and changed timer durations on replay ([#57](https://github.com/orcher-io/sdk-core/issues/57)) ([69460ad](https://github.com/orcher-io/sdk-core/commit/69460ad2821c73d79c1a104c1b6a487aa69ffb66)), closes [#14](https://github.com/orcher-io/sdk-core/issues/14)


### Documentation

* bind step-id schemes and history lineage at first activation ([#55](https://github.com/orcher-io/sdk-core/issues/55)) ([3930b49](https://github.com/orcher-io/sdk-core/commit/3930b49acb3e49ab2d632d3dc1900e7326ed7cc3))
* design the shared worker host ([#62](https://github.com/orcher-io/sdk-core/issues/62)) ([4109739](https://github.com/orcher-io/sdk-core/commit/4109739ffabf329f013c2875beb6cc192aa7ecaa))

## [0.11.0](https://github.com/orcher-io/sdk-core/compare/v0.10.1...v0.11.0) (2026-10-12)


### ⚠ BREAKING CHANGES

* the proto types sdk-core uses and re-exports are now orcher-proto 0.3's. An SDK that also depends on orcher-proto directly must move to 0.3 in the same change, or its build holds two versions of the generated types that do not match. sdk-rust, sdk-py and sdk-ts all compile unchanged with orcher-sdk-core 0.11 and orcher-proto 0.3.

### Features

* build on orcher-proto 0.3 ([#53](https://github.com/orcher-io/sdk-core/issues/53)) ([c348eb6](https://github.com/orcher-io/sdk-core/commit/c348eb66e8988e6577500bf9af26c02eb1f9a160))
* decide in core which work drivers a worker starts ([#49](https://github.com/orcher-io/sdk-core/issues/49)) ([5918217](https://github.com/orcher-io/sdk-core/commit/5918217e92bb6094c51a8283c50ae098156ef857))
* record workflow activations to replay runs without an engine ([#52](https://github.com/orcher-io/sdk-core/issues/52)) ([8bd5011](https://github.com/orcher-io/sdk-core/commit/8bd50111f947101c1b0004b5db2c55c09340a086))
* say how a workflow ended when it returns no result ([#47](https://github.com/orcher-io/sdk-core/issues/47)) ([7725a68](https://github.com/orcher-io/sdk-core/commit/7725a68259d5899d04afc1c86afdbb3cbeae4cd7)), closes [#16](https://github.com/orcher-io/sdk-core/issues/16)


### Bug Fixes

* report a proxy's error page as the engine being unavailable ([#48](https://github.com/orcher-io/sdk-core/issues/48)) ([41043ed](https://github.com/orcher-io/sdk-core/commit/41043edf8261ee01121c82342bbb20c324010e1c)), closes [#6](https://github.com/orcher-io/sdk-core/issues/6)


### Documentation

* design the v1 kernel protocol ([#51](https://github.com/orcher-io/sdk-core/issues/51)) ([7cf5aee](https://github.com/orcher-io/sdk-core/commit/7cf5aee43ef76ad62eaf149985ac0d56d458117b))

## [0.10.1](https://github.com/orcher-io/sdk-core/compare/v0.10.0...v0.10.1) (2026-10-11)


### Bug Fixes

* never print an API key or mTLS private key in Debug output ([#45](https://github.com/orcher-io/sdk-core/issues/45)) ([b9657f2](https://github.com/orcher-io/sdk-core/commit/b9657f2cf444664c453b36c14e5d196c11be1ba1))
* return every float in a payload as the same number ([#46](https://github.com/orcher-io/sdk-core/issues/46)) ([8384be2](https://github.com/orcher-io/sdk-core/commit/8384be23da07a9d7187e6977ccec53eba06871dc)), closes [#4](https://github.com/orcher-io/sdk-core/issues/4)


### Changes

* give worker capacity one home in worker/governor ([#23](https://github.com/orcher-io/sdk-core/issues/23)) ([d4966ab](https://github.com/orcher-io/sdk-core/commit/d4966ab1417b13e2785a16549f63fae8483e3678))
* organise sources by role (state, protocol, worker drivers, transport, payload) ([#22](https://github.com/orcher-io/sdk-core/issues/22)) ([a1d7f62](https://github.com/orcher-io/sdk-core/commit/a1d7f62120559df1fc46a80b2e3bfb41e6663a8b))

## [0.10.0](https://github.com/orcher-io/sdk-core/compare/v0.9.2...v0.10.0) (2026-10-08)


### ⚠ BREAKING CHANGES

* `orcher_sdk_core::proto` now re-exports orcher-proto 0.2, so a crate that also depends on orcher-proto directly moves to 0.2 with it.

### Features

* build against orcher-proto 0.2, with a cancellation cleanup limit and the worker protocol version ([#20](https://github.com/orcher-io/sdk-core/issues/20)) ([fd8cf1a](https://github.com/orcher-io/sdk-core/commit/fd8cf1ab851d856af6af86638e9d77a6419fc2c3))

## [0.9.2](https://github.com/orcher-io/sdk-core/compare/v0.9.1...v0.9.2) (2026-10-08)


### Bug Fixes

* use TLS for https:// addresses without a TlsConfig and name transport error causes ([#18](https://github.com/orcher-io/sdk-core/issues/18)) ([40893aa](https://github.com/orcher-io/sdk-core/commit/40893aa51bccfc9bf37c7251d3925675445356f4))

## [0.9.1](https://github.com/orcher-io/sdk-core/compare/v0.9.0...v0.9.1) (2026-10-07)


### Bug Fixes

* let a running registration driver be stopped so the worker deregisters ([#15](https://github.com/orcher-io/sdk-core/issues/15)) ([408af46](https://github.com/orcher-io/sdk-core/commit/408af46f1ebf316c072802472f075c6c63daeaab))

## [0.9.0](https://github.com/orcher-io/sdk-core/compare/v0.8.2...v0.9.0) (2026-10-05)


### ⚠ BREAKING CHANGES

* `ExecutionResult` has a new field, `reached_steps`, and is `#[non_exhaustive]`; build one with `ExecutionResult::success` or `ExecutionResult::failed`. A non-deterministic activation is retried rather than reported to the engine as a non-retryable `NonDeterminismError` failure.

### Bug Fixes

* catch a replay that leaves recorded steps behind, and retry it instead of failing the run ([#13](https://github.com/orcher-io/sdk-core/issues/13)) ([5323169](https://github.com/orcher-io/sdk-core/commit/532316924fe0d19d9a6a98397676a0b1c4446450))


### Documentation

* read the version badge from the registry with a short cache ([#11](https://github.com/orcher-io/sdk-core/issues/11)) ([ebccb3c](https://github.com/orcher-io/sdk-core/commit/ebccb3c75a790bd70d6d1a21d6fd34179153dbe1))

## [0.8.2](https://github.com/orcher-io/sdk-core/compare/v0.8.1...v0.8.2) (2026-10-04)


### Bug Fixes

* show the README banner on the package registries ([#9](https://github.com/orcher-io/sdk-core/issues/9)) ([77a3117](https://github.com/orcher-io/sdk-core/commit/77a31171f613d0575429260e56e1e0f69e01435a))

## [0.8.1](https://github.com/orcher-io/sdk-core/compare/v0.8.0...v0.8.1) (2026-10-04)


### Bug Fixes

* send and receive messages up to 32 MiB and fail what is too large instead of resending it ([#7](https://github.com/orcher-io/sdk-core/issues/7)) ([8fb58d8](https://github.com/orcher-io/sdk-core/commit/8fb58d8ba007f0c2c64afe2edb0237abef336c4e))


### Changes

* decrement the worker metrics without the deprecated fetch_update ([#2](https://github.com/orcher-io/sdk-core/issues/2)) ([f5ee77c](https://github.com/orcher-io/sdk-core/commit/f5ee77c6a88989b61ccb627620c01ecb33bef3fb))


### Documentation

* rebuild the README in the ORCHER template ([#1](https://github.com/orcher-io/sdk-core/issues/1)) ([5787874](https://github.com/orcher-io/sdk-core/commit/57878742b3f9589ac333ed5862010977fce4871e))

## Changelog
