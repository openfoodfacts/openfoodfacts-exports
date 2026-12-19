# Changelog

## [0.14.1](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.14.0...v0.14.1) (2026-12-19)


### Bug Fixes

* accept fractional Unix timestamps in Product ([#157](https://github.com/openfoodfacts/openfoodfacts-exports/issues/157)) ([943f052](https://github.com/openfoodfacts/openfoodfacts-exports/commit/943f052113d8536b458253c6cf0fe03924d7e8fe))
* **ci:** pin actions/github-script@v9.0.0 in actions.lock ([b5a199e](https://github.com/openfoodfacts/openfoodfacts-exports/commit/b5a199ec05af97016fc124875d7f70f9c4126833))
* **ci:** scope pull_request_target concurrency group by PR number ([#154](https://github.com/openfoodfacts/openfoodfacts-exports/issues/154)) ([9b52c3b](https://github.com/openfoodfacts/openfoodfacts-exports/commit/9b52c3b2cdd9dab005c176909b1ffbd1732a1819))
* concurrency and old style pinning (will undraft when new pinning is ready) ([#127](https://github.com/openfoodfacts/openfoodfacts-exports/issues/127)) ([94d0e24](https://github.com/openfoodfacts/openfoodfacts-exports/commit/94d0e2498a6d23de527c23cb256090feb694904d))


### Technical

* **deps:** bump certifi from 2024.8.30 to 2026.10.18 ([#118](https://github.com/openfoodfacts/openfoodfacts-exports/issues/118)) ([075d520](https://github.com/openfoodfacts/openfoodfacts-exports/commit/075d520318a1383c51a1bda2c9c1b635a120e388))
* **deps:** bump idna from 3.10 to 3.15 ([#123](https://github.com/openfoodfacts/openfoodfacts-exports/issues/123)) ([ed42f7a](https://github.com/openfoodfacts/openfoodfacts-exports/commit/ed42f7af11e39947915262ae5a107fe2aa61a684))
* **deps:** bump requests from 2.32.3 to 2.33.0 ([#117](https://github.com/openfoodfacts/openfoodfacts-exports/issues/117)) ([40ecbbb](https://github.com/openfoodfacts/openfoodfacts-exports/commit/40ecbbbb27e2d84372cc89cc24c804dff8276459))
* **deps:** bump the dev-linting-and-typing group across 1 directory with 4 updates ([#142](https://github.com/openfoodfacts/openfoodfacts-exports/issues/142)) ([5822a07](https://github.com/openfoodfacts/openfoodfacts-exports/commit/5822a079fb37da52e2d38c5fef2bd9b3e26b3850))
* **deps:** bump virtualenv from 20.27.1 to 21.14.13 ([#120](https://github.com/openfoodfacts/openfoodfacts-exports/issues/120)) ([319651e](https://github.com/openfoodfacts/openfoodfacts-exports/commit/319651ebab49bc413232b0bd35d4a109af8bcf2f))
* explain the product history exports ([#165](https://github.com/openfoodfacts/openfoodfacts-exports/issues/165)) ([3e509df](https://github.com/openfoodfacts/openfoodfacts-exports/commit/3e509dfccd33250bd8f562fe8f058801c19b6b9e))
* explain the recent changes export ([#149](https://github.com/openfoodfacts/openfoodfacts-exports/issues/149)) ([6410e32](https://github.com/openfoodfacts/openfoodfacts-exports/commit/6410e32f29c4eb2e7ab5e28aad4af1c9ed253d38))
* link the mobile product export ([#161](https://github.com/openfoodfacts/openfoodfacts-exports/issues/161)) ([80ddc4c](https://github.com/openfoodfacts/openfoodfacts-exports/commit/80ddc4c0a022cea06549e141dbc413a4b944316b))
* link to the four public data download pages ([#153](https://github.com/openfoodfacts/openfoodfacts-exports/issues/153)) ([c635b44](https://github.com/openfoodfacts/openfoodfacts-exports/commit/c635b44ec2eec880fd6c25b616718590032106b5))

## [0.14.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.13.1...v0.14.0) (2026-11-03)


### Features

* **Prices:** add missing price, proof, location & product fields to Open Prices export ([#115](https://github.com/openfoodfacts/openfoodfacts-exports/issues/115)) ([dabfd87](https://github.com/openfoodfacts/openfoodfacts-exports/commit/dabfd87b109790952dabe9edde8d1c2b914af2f6))
* **Prices:** add product fields to Open Prices export ([#111](https://github.com/openfoodfacts/openfoodfacts-exports/issues/111)) ([5b10ede](https://github.com/openfoodfacts/openfoodfacts-exports/commit/5b10ede49c776ff23cd193cf6195cb722dad1d40))


### Bug Fixes

* delay dataset export at 9AM (UTC) ([7b5d9bc](https://github.com/openfoodfacts/openfoodfacts-exports/commit/7b5d9bcf56343d696091cdc837af49dd8f40df3e))
* **Prices:** don't fail the export when a price's proof or location is missing ([#114](https://github.com/openfoodfacts/openfoodfacts-exports/issues/114)) ([fe557b8](https://github.com/openfoodfacts/openfoodfacts-exports/commit/fe557b8a2bf25142546305707d73dc6e45226f8e))


### Technical

* **Prices:** document the redundant fields not exported in the Open Prices export ([#112](https://github.com/openfoodfacts/openfoodfacts-exports/issues/112)) ([bcd9bc8](https://github.com/openfoodfacts/openfoodfacts-exports/commit/bcd9bc803e425c19fb1a8c4a204b2395d3296535))

## [0.13.1](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.13.0...v0.13.1) (2026-10-20)


### Bug Fixes

* run dataset export at 8AM (UTC) ([52d1a48](https://github.com/openfoodfacts/openfoodfacts-exports/commit/52d1a48fbb64b2fc8e97fa2436969a5ff4227f48))


### Technical

* **deps:** upgrade openfoodfacts-python ([332ff9e](https://github.com/openfoodfacts/openfoodfacts-exports/commit/332ff9e594388500a04ab77064ac27c6a990a1fb))
* enable CSV push to AWS S3 ([d2be8fc](https://github.com/openfoodfacts/openfoodfacts-exports/commit/d2be8fc978a7edd76ba5162b1d47e0750fdcec33))

## [0.13.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.12.0...v0.13.0) (2026-10-20)


### Features

* historical events pipeline ([#84](https://github.com/openfoodfacts/openfoodfacts-exports/issues/84)) ([5558be5](https://github.com/openfoodfacts/openfoodfacts-exports/commit/5558be589145182e6bc283adb51e73a6d1682bf3)), closes [#70](https://github.com/openfoodfacts/openfoodfacts-exports/issues/70)


### Bug Fixes

* fix localized field name for fr CSV ([#107](https://github.com/openfoodfacts/openfoodfacts-exports/issues/107)) ([01c164f](https://github.com/openfoodfacts/openfoodfacts-exports/commit/01c164f40e7ec5de30304fea7d4f15294f1d9754))


### Technical

* align Ruff version ([#104](https://github.com/openfoodfacts/openfoodfacts-exports/issues/104)) ([390e4a5](https://github.com/openfoodfacts/openfoodfacts-exports/commit/390e4a573cfb99839c45e905b4ea8d8a2930c9a8))
* **deps:** bump urllib3 from 2.2.3 to 2.8.0 ([#100](https://github.com/openfoodfacts/openfoodfacts-exports/issues/100)) ([87cc704](https://github.com/openfoodfacts/openfoodfacts-exports/commit/87cc7041940a5a0bb3cbd717ec23f24f20a56d80))
* upgrade release please to version 5 ([079a326](https://github.com/openfoodfacts/openfoodfacts-exports/commit/079a32666a2335fd45c05166a98d79eb511d13ac))

## [0.12.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.11.0...v0.12.0) (2026-10-19)


### Features

* add fr CSV export ([#105](https://github.com/openfoodfacts/openfoodfacts-exports/issues/105)) ([97cefb4](https://github.com/openfoodfacts/openfoodfacts-exports/commit/97cefb457d51506bd360f9ce01477abb7e1689bf))
* export streaming food CSV with gzip and Zstandard ([#97](https://github.com/openfoodfacts/openfoodfacts-exports/issues/97)) ([5bd2c7f](https://github.com/openfoodfacts/openfoodfacts-exports/commit/5bd2c7f171e9b0fff2f5a8de347d3d92fc0e8707))


### Bug Fixes

* fix unit test ([3224587](https://github.com/openfoodfacts/openfoodfacts-exports/commit/3224587c8883cdf6998faffccc26c1e7d28f4207))
* turn a warning log message into debug ([c8375f5](https://github.com/openfoodfacts/openfoodfacts-exports/commit/c8375f5fe58cf626b1d7a393abc3063ec523a03b))
* validate Parquet exports and retry uploads separately ([#96](https://github.com/openfoodfacts/openfoodfacts-exports/issues/96)) ([c098643](https://github.com/openfoodfacts/openfoodfacts-exports/commit/c098643f6f14bb1fa6fa2a4192d870933077a1d9))

## [0.11.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.10.0...v0.11.0) (2026-10-14)


### Features

* add disk cache during revision upload to speed up process ([#101](https://github.com/openfoodfacts/openfoodfacts-exports/issues/101)) ([a195dd7](https://github.com/openfoodfacts/openfoodfacts-exports/commit/a195dd7c30d50209948a2358bb3fa0a8ba7e535c))
* export Open Pet Food Facts data as parquet file ([#99](https://github.com/openfoodfacts/openfoodfacts-exports/issues/99)) ([4949007](https://github.com/openfoodfacts/openfoodfacts-exports/commit/4949007f81e3c5b0405bc2e5cf0608f26ade5f68))
* update hand on data tutorial ([d030db6](https://github.com/openfoodfacts/openfoodfacts-exports/commit/d030db6553c902133773288492593a7faa18259a))


### Bug Fixes

* Change label from 'matomo' to 'Open Prices' ([9a8408f](https://github.com/openfoodfacts/openfoodfacts-exports/commit/9a8408f098a9bad9d6f9e3c79e2e8cfdec37f9e9))
* small update to tutorial instructions ([53351c5](https://github.com/openfoodfacts/openfoodfacts-exports/commit/53351c54b6b5e4a7a39367d7fc5c77672783cf04))

## [0.10.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.9.0...v0.10.0) (2026-09-21)


### Features

* add revision and history file mass upload ([#83](https://github.com/openfoodfacts/openfoodfacts-exports/issues/83)) ([2250212](https://github.com/openfoodfacts/openfoodfacts-exports/commit/22502123ec92d090ade32e4ad893ebcc69aa9d35))

## [0.9.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.8.1...v0.9.0) (2026-07-16)


### Features

* add offline historical events generator ([#81](https://github.com/openfoodfacts/openfoodfacts-exports/issues/81)) ([000f52e](https://github.com/openfoodfacts/openfoodfacts-exports/commit/000f52e4cb70fdddeba209dbc42a2ebe6de0054f)), closes [#70](https://github.com/openfoodfacts/openfoodfacts-exports/issues/70)


### Bug Fixes

* add warning logs in flatten_diffs ([158f5c7](https://github.com/openfoodfacts/openfoodfacts-exports/commit/158f5c79b2bca4f40ffe8d6c909b268a61ca4c00))
* fix typing error in test file ([b1b0bcb](https://github.com/openfoodfacts/openfoodfacts-exports/commit/b1b0bcbc482d3f1470ff057253cc8723c07c2c3c))
* improve unit tests ([92d7b74](https://github.com/openfoodfacts/openfoodfacts-exports/commit/92d7b7473f7954c2849a1a52a1e545b4414d47d3))
* remove user IDs from product revision ([541bbd2](https://github.com/openfoodfacts/openfoodfacts-exports/commit/541bbd22f74a0cdb6661520ac9fc36152ea16b5f))
* use pydantic models & enum ([09132ab](https://github.com/openfoodfacts/openfoodfacts-exports/commit/09132ab38e547cbf37c85c4bb9d577c4f0e9c0be))
* wait 2s before processing product update ([99efc6e](https://github.com/openfoodfacts/openfoodfacts-exports/commit/99efc6e1af06d12237be9745ca960ce9f69c8ee3))

## [0.8.1](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.8.0...v0.8.1) (2026-06-11)


### Bug Fixes

* add content-type when uploading revisions ([0121b38](https://github.com/openfoodfacts/openfoodfacts-exports/commit/0121b3894f3278061bc2dbde78ab120278b90ce0))

## [0.8.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.7.3...v0.8.0) (2026-06-11)


### Features

* export new product revisions to S3 ([#77](https://github.com/openfoodfacts/openfoodfacts-exports/issues/77)) ([ea2b151](https://github.com/openfoodfacts/openfoodfacts-exports/commit/ea2b151e1248a30ba45199e0703c2191452aef85))


### Bug Fixes

* lint utils.py ([eec86fa](https://github.com/openfoodfacts/openfoodfacts-exports/commit/eec86fa25c3fe4cc65a7df68b61f2d01634dd6f4))

## [0.7.3](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.7.2...v0.7.3) (2026-06-05)


### Bug Fixes

* add User-Agent when downloading images ([3e4f5a6](https://github.com/openfoodfacts/openfoodfacts-exports/commit/3e4f5a63cbc7ca662b2597cb6e8eb07244de36cc))
* always initialize sentry when running CLI commands ([6b42fbf](https://github.com/openfoodfacts/openfoodfacts-exports/commit/6b42fbf9e4dcb6486c709d47c0f7edf7fca6ca02))

## [0.7.2](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.7.1...v0.7.2) (2026-06-05)


### Bug Fixes

* wait 2s before processing image upload if event arrived too early ([f48027e](https://github.com/openfoodfacts/openfoodfacts-exports/commit/f48027e8cea0f311f2ca030662ac07a1e1833cce))

## [0.7.1](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.7.0...v0.7.1) (2026-06-05)


### Bug Fixes

* use static.openfoodfacts.org subdomain when syncing images to S3 ([#73](https://github.com/openfoodfacts/openfoodfacts-exports/issues/73)) ([2ec124f](https://github.com/openfoodfacts/openfoodfacts-exports/commit/2ec124faa4be8272c0588876e0ae161d53afd860))

## [0.7.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.6.4...v0.7.0) (2026-06-05)


### Features

* add an update listener that updates images on S3 ([#71](https://github.com/openfoodfacts/openfoodfacts-exports/issues/71)) ([2c29798](https://github.com/openfoodfacts/openfoodfacts-exports/commit/2c29798f65690bcc18d065898c9b8340ebaf7e32))

## [0.6.4](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.6.3...v0.6.4) (2026-03-26)


### Bug Fixes

* ecoscore_* fields were renamed into environmental_score_* ([#65](https://github.com/openfoodfacts/openfoodfacts-exports/issues/65)) ([1294b1c](https://github.com/openfoodfacts/openfoodfacts-exports/commit/1294b1c2203185fa89ff7314710771a115c5a4a0))

## [0.6.3](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.6.2...v0.6.3) (2026-03-11)


### Bug Fixes

* catch error while validating Products ([0452b7a](https://github.com/openfoodfacts/openfoodfacts-exports/commit/0452b7a93e4511542e0fc9a49a402d9222eb2d42))

## [0.6.2](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.6.1...v0.6.2) (2026-03-09)


### Bug Fixes

* fix type issue with Product Opener new nutrition schema ([#62](https://github.com/openfoodfacts/openfoodfacts-exports/issues/62)) ([fc4db91](https://github.com/openfoodfacts/openfoodfacts-exports/commit/fc4db914a63bef993da9f6b5aed04fbd564f1f5d))

## [0.6.1](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.6.0...v0.6.1) (2026-02-19)


### Bug Fixes

* fix release please config ([#59](https://github.com/openfoodfacts/openfoodfacts-exports/issues/59)) ([049dd59](https://github.com/openfoodfacts/openfoodfacts-exports/commit/049dd59fdaa9f6d34b74ec1bbce5987201aeb221))

## [0.6.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.5.2...v0.6.0) (2026-02-16)


### Features

* support new nutrition schema ([#55](https://github.com/openfoodfacts/openfoodfacts-exports/issues/55)) ([4d6412f](https://github.com/openfoodfacts/openfoodfacts-exports/commit/4d6412f4ede6ec0ce5589a7e419b44a237b8f999))


### Documentation

* tutorial hands on data ([#52](https://github.com/openfoodfacts/openfoodfacts-exports/issues/52)) ([62acf8d](https://github.com/openfoodfacts/openfoodfacts-exports/commit/62acf8d7c904a674cef3602df03f5d2496c99013))

## [0.5.2](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.5.1...v0.5.2) (2025-09-18)


### Bug Fixes

* enable pushing mobile dump to S3 in production ([#46](https://github.com/openfoodfacts/openfoodfacts-exports/issues/46)) ([895a44b](https://github.com/openfoodfacts/openfoodfacts-exports/commit/895a44bed6e0cfa59b18a0f1b3818fbd3b30e00d))
* **prices:** increase decimal count to 3 for price related fields ([#49](https://github.com/openfoodfacts/openfoodfacts-exports/issues/49)) ([7e6233e](https://github.com/openfoodfacts/openfoodfacts-exports/commit/7e6233e519b13810ee66cc4ce5c2be906faa3f72))

## [0.5.1](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.5.0...v0.5.1) (2025-06-13)


### Bug Fixes

* bump Open Food Facts SDK ([e69e11d](https://github.com/openfoodfacts/openfoodfacts-exports/commit/e69e11d657d92d3e1585186733e92cd956ac72f6))

## [0.5.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.4.2...v0.5.0) (2025-05-21)


### Features

* add categories_properties to exported food ([#38](https://github.com/openfoodfacts/openfoodfacts-exports/issues/38)) ([9b32b19](https://github.com/openfoodfacts/openfoodfacts-exports/commit/9b32b198b2100d4dcb33e7a27aae2afba5f85d99))
* Make the project into a python package ([#36](https://github.com/openfoodfacts/openfoodfacts-exports/issues/36)) ([1a48716](https://github.com/openfoodfacts/openfoodfacts-exports/commit/1a487164e554fd40c941d1722eaafd1514dbfada))
* use pytest `tmp_path` ([#40](https://github.com/openfoodfacts/openfoodfacts-exports/issues/40)) ([944e17c](https://github.com/openfoodfacts/openfoodfacts-exports/commit/944e17c97a9572799771083f8c21e18f525e98f8))


### Bug Fixes

* receipt quantity ([#37](https://github.com/openfoodfacts/openfoodfacts-exports/issues/37)) ([03a8095](https://github.com/openfoodfacts/openfoodfacts-exports/commit/03a80955437c20a63c2932658df1d2305fb9fd43))
* receipt_quantity to float ([03a8095](https://github.com/openfoodfacts/openfoodfacts-exports/commit/03a80955437c20a63c2932658df1d2305fb9fd43))
* support new `images` schema by converting to legacy schema ([#41](https://github.com/openfoodfacts/openfoodfacts-exports/issues/41)) ([0163102](https://github.com/openfoodfacts/openfoodfacts-exports/commit/016310241fbc8251bded52f3ee7012380713f7b8))
* support new images schema by converting to legacy schema ([0163102](https://github.com/openfoodfacts/openfoodfacts-exports/commit/016310241fbc8251bded52f3ee7012380713f7b8))

## [0.4.2](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.4.1...v0.4.2) (2025-03-07)


### Bug Fixes

* :bug: Nova_groups pydantic error fixed ([#30](https://github.com/openfoodfacts/openfoodfacts-exports/issues/30)) ([3531fc3](https://github.com/openfoodfacts/openfoodfacts-exports/commit/3531fc310be4ab8b391810d12909a044906b3729))
* :sparkles: Add rev key to Images in Parquet ([#22](https://github.com/openfoodfacts/openfoodfacts-exports/issues/22)) ([061566c](https://github.com/openfoodfacts/openfoodfacts-exports/commit/061566c4513bb9855f95f83968a69a8c356a7b36))
* add new Price.discount_type field ([#25](https://github.com/openfoodfacts/openfoodfacts-exports/issues/25)) ([e4c7dc7](https://github.com/openfoodfacts/openfoodfacts-exports/commit/e4c7dc71dd562fc18a600f2fde124461b22e36c9))

## [0.4.1](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.4.0...v0.4.1) (2024-11-28)


### Bug Fixes

* add new Price.type field ([#17](https://github.com/openfoodfacts/openfoodfacts-exports/issues/17)) ([98ba8e1](https://github.com/openfoodfacts/openfoodfacts-exports/commit/98ba8e1cb1e27057d96b8bca73511cf0a8d9ad2f))

## [0.4.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.3.0...v0.4.0) (2024-11-20)


### Features

* add Open Prices export ([30c83a4](https://github.com/openfoodfacts/openfoodfacts-exports/commit/30c83a44b80b129d849da1231b90d5727587e720))
* export Open Beauty Facts data as parquet file ([#15](https://github.com/openfoodfacts/openfoodfacts-exports/issues/15)) ([095e0b1](https://github.com/openfoodfacts/openfoodfacts-exports/commit/095e0b1586a3ca6521db933d226ac816de8ac4aa))

## [0.3.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.2.1...v0.3.0) (2024-11-18)


### Features

* add new fields to Parquet dump ([#12](https://github.com/openfoodfacts/openfoodfacts-exports/issues/12)) ([51ab153](https://github.com/openfoodfacts/openfoodfacts-exports/commit/51ab153fda91397b367cfabac29a5a20613067a8))


### Dependencies

* upgrade openfoodfacts package ([#13](https://github.com/openfoodfacts/openfoodfacts-exports/issues/13)) ([2e01519](https://github.com/openfoodfacts/openfoodfacts-exports/commit/2e015195ad9bbd98c7551e89865b8d1440bfebb9))

## [0.2.1](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.2.0...v0.2.1) (2024-11-18)


### Bug Fixes

* add and update fields in parquet export ([#10](https://github.com/openfoodfacts/openfoodfacts-exports/issues/10)) ([5b99a3f](https://github.com/openfoodfacts/openfoodfacts-exports/commit/5b99a3fc2860cb55502cbc6992056850b42e5810))

## [0.2.0](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.1.1...v0.2.0) (2024-11-15)


### Features

* :fire: Postprocess parquet: images field ([#6](https://github.com/openfoodfacts/openfoodfacts-exports/issues/6)) ([48e21b3](https://github.com/openfoodfacts/openfoodfacts-exports/commit/48e21b35312ef63f9cc3f913d1a8854ce5e00a51))
* declare the schema of the Parquet file ([#8](https://github.com/openfoodfacts/openfoodfacts-exports/issues/8)) ([309b4f7](https://github.com/openfoodfacts/openfoodfacts-exports/commit/309b4f73009424be65d712d2798f11bf7525d952))


### Bug Fixes

* add a validator to parse image sizes ([9dd2530](https://github.com/openfoodfacts/openfoodfacts-exports/commit/9dd25300b6d8c85004de39a1f1f36dab9f3e42fc))
* fix ignore_extra_sizes method ([bcc0e9b](https://github.com/openfoodfacts/openfoodfacts-exports/commit/bcc0e9be40ac8800136b063be24d943c33c7ac8e))
* increase job timeouts ([8b3b5cc](https://github.com/openfoodfacts/openfoodfacts-exports/commit/8b3b5cc420d404ae6effdc38892c330a0623e13b))
* increase row_group_size for Parquet generation ([5aaefa5](https://github.com/openfoodfacts/openfoodfacts-exports/commit/5aaefa5ee68083c6a7ffc8e4b0dbcfccd1fa1174))
* launch rq workers using CLI to init sentry ([2c7d0d7](https://github.com/openfoodfacts/openfoodfacts-exports/commit/2c7d0d76f16dd67cc2620f259c469a3a1afdf43e))
* use int64 for number_of_units ([824effa](https://github.com/openfoodfacts/openfoodfacts-exports/commit/824effa6565dede6faf68b60d999f6e12c5e6681))

## [0.1.1](https://github.com/openfoodfacts/openfoodfacts-exports/compare/v0.1.0...v0.1.1) (2024-11-12)


### Bug Fixes

* fix deployment & push dataset to Hugging Face ([#3](https://github.com/openfoodfacts/openfoodfacts-exports/issues/3)) ([b3c8f58](https://github.com/openfoodfacts/openfoodfacts-exports/commit/b3c8f58491007e3e8e6a4e266e1dacf90bcf02cf))

## 0.1.0 (2024-11-12)


### Features

* add first version of the codebase ([351c532](https://github.com/openfoodfacts/openfoodfacts-exports/commit/351c532e81f2f6f987fb4b0fa8e7b6b7d251baa7))
* add mobile app dump ([709e687](https://github.com/openfoodfacts/openfoodfacts-exports/commit/709e687184736c3a9938c1e91ca8105d4f64f4bc))
* add new command to launch export job ([7a1dcc7](https://github.com/openfoodfacts/openfoodfacts-exports/commit/7a1dcc769e11851749c9bff49ff58d7058999964))
* push mobile dataset to AWS S3 ([ebef351](https://github.com/openfoodfacts/openfoodfacts-exports/commit/ebef351881b39691398e44693d83211a1592fc51))
* try to export mobile dumps as gzipped TSV ([4ac0400](https://github.com/openfoodfacts/openfoodfacts-exports/commit/4ac04003dc350196a5f67a64174edd507fae497c))


### Bug Fixes

* add Sentry integration in launch-export CLI command ([666ec6c](https://github.com/openfoodfacts/openfoodfacts-exports/commit/666ec6c8f159848813a1cb111b9e759b691c68ad))
* don't download again the file if it didn't change ([70af15f](https://github.com/openfoodfacts/openfoodfacts-exports/commit/70af15fc3334812189169c7591d1fcc68e8f5dd8))
* don't use Path.rename if files are on different filesystems ([c11f827](https://github.com/openfoodfacts/openfoodfacts-exports/commit/c11f827d376a03ef96390f3848ec24b4b2d576aa))
* increase job timeout ([a3b6a1d](https://github.com/openfoodfacts/openfoodfacts-exports/commit/a3b6a1d63cce6e21d62721e1af872782ecea4a20))


### Dependencies

* add ruff as a dev dependency ([fa817c3](https://github.com/openfoodfacts/openfoodfacts-exports/commit/fa817c3192d4d49c498e7cc7611cb64d74756b80))


### Documentation

* add comment in container-build.yml ([27fd0a7](https://github.com/openfoodfacts/openfoodfacts-exports/commit/27fd0a7d2be48c4358db3dc4e7eea9e3fde2f825))
* add docstring ([c7f43d1](https://github.com/openfoodfacts/openfoodfacts-exports/commit/c7f43d1a7878b5ceaa2825795b450407cce2c191))
* update README.md ([e49daa1](https://github.com/openfoodfacts/openfoodfacts-exports/commit/e49daa17699956f50770df5da36defe7c7654935))
