# 0.9.0 (Wed Dec 02 2026)

#### 🚀 Enhancement

- Name the matrix flags in the Test job names [#151](https://github.com/datalad/datalad-fuse/pull/151) ([@claude](https://github.com/claude) [@CodyCBakerPhD](https://github.com/CodyCBakerPhD))
- Add `get_shared_adapter()` for convenience + boost remfile to ~1.1.17 for "size" arg [#149](https://github.com/datalad/datalad-fuse/pull/149) ([@claude](https://github.com/claude) [@CodyCBakerPhD](https://github.com/CodyCBakerPhD))

#### 🐛 Bug Fix

- Do not leave git pipes unclosed in a clone without git-annex initialized [#147](https://github.com/datalad/datalad-fuse/pull/147) ([@claude](https://github.com/claude) [@CodyCBakerPhD](https://github.com/CodyCBakerPhD))
- Pass remfile its public `size=` argument; require remfile 0.1.17 [#150](https://github.com/datalad/datalad-fuse/pull/150) ([@claude](https://github.com/claude) [@CodyCBakerPhD](https://github.com/CodyCBakerPhD))

#### Authors: 2

- Claude ([@claude](https://github.com/claude))
- Cody Baker ([@CodyCBakerPhD](https://github.com/CodyCBakerPhD))

---

# 0.8.2 (Mon Nov 09 2026)

#### 🏠 Internal

- BF(CI): publish to PyPI via trusted publishing; SPDX license metadata [#146](https://github.com/datalad/datalad-fuse/pull/146) ([@yarikoptic](https://github.com/yarikoptic))

#### Authors: 1

- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.8.1 (Mon Nov 09 2026)

#### 📝 Documentation

- DOC: reflect the 0.8.0 release; document init_annex; fix cache-clear help [#145](https://github.com/datalad/datalad-fuse/pull/145) ([@yarikoptic](https://github.com/yarikoptic))

#### Authors: 1

- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.8.0 (Mon Nov 02 2026)

#### 🚀 Enhancement

- ENH: add remfile backend with pluggable backend architecture [#131](https://github.com/datalad/datalad-fuse/pull/131) ([@yarikoptic](https://github.com/yarikoptic))

#### 🐛 Bug Fix

- Opt-out of initializing git-annex when reading a dataset [#141](https://github.com/datalad/datalad-fuse/pull/141) ([@claude](https://github.com/claude) [@CodyCBakerPhD](https://github.com/CodyCBakerPhD))
- Fix the failing daily Test runs (network/Forgejo jobs) [#143](https://github.com/datalad/datalad-fuse/pull/143) ([@claude](https://github.com/claude) [@CodyCBakerPhD](https://github.com/CodyCBakerPhD))

#### Authors: 3

- Claude ([@claude](https://github.com/claude))
- Cody Baker ([@CodyCBakerPhD](https://github.com/CodyCBakerPhD))
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.7.0 (Tue Oct 20 2026)

#### 🚀 Enhancement

- RF: switch from unmaintained fusepy to mfusepy [#139](https://github.com/datalad/datalad-fuse/pull/139) (yaroslav.o.halchenko@dartmouth.edu)
- ENH: add S3 exporttree URL fallback for legacy annex exported OpenNeuro datasets [#133](https://github.com/datalad/datalad-fuse/pull/133) (yaroslav.o.halchenko@dartmouth.edu)

#### 🐛 Bug Fix

- BF+ENH(TST): stabilize test_parallel_access; add py313-libfuse CI job [#136](https://github.com/datalad/datalad-fuse/pull/136) (yaroslav.o.halchenko@dartmouth.edu)

#### 🏠 Internal

- [gh-actions](deps): Bump actions/setup-python from 6 to 7 [#137](https://github.com/datalad/datalad-fuse/pull/137) ([@dependabot[bot]](https://github.com/dependabot[bot]))
- [gh-actions](deps): Bump codecov/codecov-action from 6 to 7 [#134](https://github.com/datalad/datalad-fuse/pull/134) ([@dependabot[bot]](https://github.com/dependabot[bot]))
- [gh-actions](deps): Bump actions/checkout from 6 to 7 [#135](https://github.com/datalad/datalad-fuse/pull/135) ([@dependabot[bot]](https://github.com/dependabot[bot]))

#### 📝 Documentation

- DOC: trim docs, fix inaccuracies and rendering issues [#140](https://github.com/datalad/datalad-fuse/pull/140) (yaroslav.o.halchenko@dartmouth.edu [@claude](https://github.com/claude))
- Add comprehensive documentation for datalad-fuse [#138](https://github.com/datalad/datalad-fuse/pull/138) (yaroslav.o.halchenko@dartmouth.edu)

#### Authors: 3

- [@dependabot[bot]](https://github.com/dependabot[bot])
- Claude ([@claude](https://github.com/claude))
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.6.0 (Wed May 06 2026)

#### 🚀 Enhancement

- Add support for forgejo-aneksjo [#127](https://github.com/datalad/datalad-fuse/pull/127) ([@yarikoptic](https://github.com/yarikoptic))

#### 🐛 Bug Fix

- Facelift: bring in changes from template ("manually") [#128](https://github.com/datalad/datalad-fuse/pull/128) ([@yarikoptic](https://github.com/yarikoptic))
- Pin setuptools<75 to fix build with _datalad_buildsupport [#128](https://github.com/datalad/datalad-fuse/pull/128) ([@yarikoptic](https://github.com/yarikoptic))

#### 🏠 Internal

- [gh-actions](deps): Bump codecov/codecov-action from 5 to 6 [#130](https://github.com/datalad/datalad-fuse/pull/130) ([@dependabot[bot]](https://github.com/dependabot[bot]))
- [gh-actions](deps): Bump actions/setup-python from 5 to 6 [#123](https://github.com/datalad/datalad-fuse/pull/123) ([@dependabot[bot]](https://github.com/dependabot[bot]))
- [gh-actions](deps): Bump actions/checkout from 4 to 6 [#125](https://github.com/datalad/datalad-fuse/pull/125) ([@dependabot[bot]](https://github.com/dependabot[bot]))

#### 🧪 Tests

- Improve testing -- matrix of runs in tox.ini and used in github CI (single workflow) [#132](https://github.com/datalad/datalad-fuse/pull/132) ([@yarikoptic](https://github.com/yarikoptic))
- Use ubuntu-22.04 until we fixup NeuroDebian APT for recent debian and ubuntu [#121](https://github.com/datalad/datalad-fuse/pull/121) ([@yarikoptic](https://github.com/yarikoptic))

#### Authors: 2

- [@dependabot[bot]](https://github.com/dependabot[bot])
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.5.2 (Fri May 16 2025)

#### 🏠 Internal

- Add codespell problem matcher action to CI [#120](https://github.com/datalad/datalad-fuse/pull/120) ([@yarikoptic](https://github.com/yarikoptic))
- Add fusepy as explicit dependency since we do import it directly as well [#117](https://github.com/datalad/datalad-fuse/pull/117) ([@yarikoptic](https://github.com/yarikoptic))
- [DATALAD RUNCMD] Make python 3.8 to be minimal python and test with it instead of EOLed 3.7 [#108](https://github.com/datalad/datalad-fuse/pull/108) ([@yarikoptic](https://github.com/yarikoptic))

#### 🧪 Tests

- [gh-actions](deps): Bump codecov/codecov-action from 4 to 5 [#119](https://github.com/datalad/datalad-fuse/pull/119) ([@dependabot[bot]](https://github.com/dependabot[bot]))
- Remove specification of user.* git config for docbuild and test CIs [#114](https://github.com/datalad/datalad-fuse/pull/114) ([@yarikoptic](https://github.com/yarikoptic))

#### Authors: 2

- [@dependabot[bot]](https://github.com/dependabot[bot])
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.5.1 (Wed Mar 20 2024)

#### 🏠 Internal

- Update versioneer to 0.29 [#110](https://github.com/datalad/datalad-fuse/pull/110) ([@jwodder](https://github.com/jwodder))

#### Authors: 1

- John T. Wodder II ([@jwodder](https://github.com/jwodder))

---

# 0.5.0 (Wed Mar 20 2024)

#### 🚀 Enhancement

- Add `--caching` option (off by default) [#104](https://github.com/datalad/datalad-fuse/pull/104) ([@jwodder](https://github.com/jwodder))

#### 🏠 Internal

- Add codespell: pre-commit config, config, and dedicated GH action; fix 2 typos [#107](https://github.com/datalad/datalad-fuse/pull/107) ([@yarikoptic](https://github.com/yarikoptic))
- [gh-actions](deps): Bump codecov/codecov-action from 3 to 4 [#102](https://github.com/datalad/datalad-fuse/pull/102) ([@dependabot[bot]](https://github.com/dependabot[bot]) [@jwodder](https://github.com/jwodder))
- [gh-actions](deps): Bump actions/setup-python from 4 to 5 [#101](https://github.com/datalad/datalad-fuse/pull/101) ([@dependabot[bot]](https://github.com/dependabot[bot]))
- [gh-actions](deps): Bump actions/checkout from 3 to 4 [#98](https://github.com/datalad/datalad-fuse/pull/98) ([@dependabot[bot]](https://github.com/dependabot[bot]))
- Get CI to pass again [#100](https://github.com/datalad/datalad-fuse/pull/100) ([@jwodder](https://github.com/jwodder))

#### 🧪 Tests

- Don't use asv 0.6.2 [#106](https://github.com/datalad/datalad-fuse/pull/106) ([@jwodder](https://github.com/jwodder))
- Partial attempt at fixing Benchmark workflow [#105](https://github.com/datalad/datalad-fuse/pull/105) ([@jwodder](https://github.com/jwodder))

#### Authors: 3

- [@dependabot[bot]](https://github.com/dependabot[bot])
- John T. Wodder II ([@jwodder](https://github.com/jwodder))
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.4.2 (Fri Feb 24 2023)

#### 🐛 Bug Fix

- Inform also under what dataset path we cannot find a url for a key [#97](https://github.com/datalad/datalad-fuse/pull/97) ([@yarikoptic](https://github.com/yarikoptic))
- Retry HTTP 5xx errors [#96](https://github.com/datalad/datalad-fuse/pull/96) ([@jwodder](https://github.com/jwodder))

#### 🧪 Tests

- Basic type-checking [#95](https://github.com/datalad/datalad-fuse/pull/95) ([@jwodder](https://github.com/jwodder))

#### Authors: 2

- John T. Wodder II ([@jwodder](https://github.com/jwodder))
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.4.1 (Mon Dec 19 2022)

#### 🐛 Bug Fix

- Support importing when FUSE is not installed [#91](https://github.com/datalad/datalad-fuse/pull/91) ([@jwodder](https://github.com/jwodder))

#### 📝 Documentation

- DOC: note that we need 3.7 not 3.6 [#92](https://github.com/datalad/datalad-fuse/pull/92) ([@yarikoptic](https://github.com/yarikoptic))

#### Authors: 2

- John T. Wodder II ([@jwodder](https://github.com/jwodder))
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.4.0 (Wed Nov 23 2022)

#### 🚀 Enhancement

- Update Python and DataLad versions [#85](https://github.com/datalad/datalad-fuse/pull/85) ([@jwodder](https://github.com/jwodder))
- Run tests also on cron and push (all branches for now) [#85](https://github.com/datalad/datalad-fuse/pull/85) ([@yarikoptic](https://github.com/yarikoptic))

#### 🐛 Bug Fix

- Add locks around fsspec operations [#83](https://github.com/datalad/datalad-fuse/pull/83) ([@jwodder](https://github.com/jwodder))

#### 🏎 Performance

- Get size of annexed files from keys where possible [#86](https://github.com/datalad/datalad-fuse/pull/86) ([@jwodder](https://github.com/jwodder))

#### Authors: 2

- John T. Wodder II ([@jwodder](https://github.com/jwodder))
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.3.1 (Thu Oct 20 2022)

#### 🏠 Internal

- Update GitHub Actions action versions [#78](https://github.com/datalad/datalad-fuse/pull/78) ([@jwodder](https://github.com/jwodder))

#### 📝 Documentation

- Fix a typo and overall replace comment with fresh from template [#81](https://github.com/datalad/datalad-fuse/pull/81) ([@yarikoptic](https://github.com/yarikoptic))

#### 🔩 Dependency Updates

- Don't use fsspec 2022.10.0 [#80](https://github.com/datalad/datalad-fuse/pull/80) ([@jwodder](https://github.com/jwodder))

#### Authors: 2

- John T. Wodder II ([@jwodder](https://github.com/jwodder))
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.3.0 (Tue Jul 05 2022)

#### 🚀 Enhancement

- Add `--allow-other` option [#77](https://github.com/datalad/datalad-fuse/pull/77) ([@jwodder](https://github.com/jwodder))

#### 🐛 Bug Fix

- DOC: Set language in Sphinx config to en [#72](https://github.com/datalad/datalad-fuse/pull/72) ([@adswa](https://github.com/adswa))

#### 🏠 Internal

- Include "data package" in project [#75](https://github.com/datalad/datalad-fuse/pull/75) ([@jwodder](https://github.com/jwodder))
- Use methodtools.lru_cache [#74](https://github.com/datalad/datalad-fuse/pull/74) ([@jwodder](https://github.com/jwodder))

#### 🧪 Tests

- Setup benchmarking with asv [#70](https://github.com/datalad/datalad-fuse/pull/70) ([@jwodder](https://github.com/jwodder))

#### Authors: 2

- Adina Wagner ([@adswa](https://github.com/adswa))
- John T. Wodder II ([@jwodder](https://github.com/jwodder))

---

# 0.2.0 (Fri Feb 18 2022)

#### 🚀 Enhancement

- RF/ENH: initial prototype for --mode-transparent (not hiding .git) [#46](https://github.com/datalad/datalad-fuse/pull/46) ([@yarikoptic](https://github.com/yarikoptic) [@jwodder](https://github.com/jwodder))

#### 🐛 Bug Fix

- Get `git status` to work under `--mode-transparent` [#57](https://github.com/datalad/datalad-fuse/pull/57) ([@jwodder](https://github.com/jwodder))
- RF: reuse is_annex_dir_or_key  at fsspec level to decide if file is annexed etc [#55](https://github.com/datalad/datalad-fuse/pull/55) ([@yarikoptic](https://github.com/yarikoptic))
- Don't pretend non-objects/ entries in .git/annex exist [#52](https://github.com/datalad/datalad-fuse/pull/52) ([@jwodder](https://github.com/jwodder) [@yarikoptic](https://github.com/yarikoptic))
- Delete cached file and try again on BlocksizeMismatchError [#43](https://github.com/datalad/datalad-fuse/pull/43) ([@jwodder](https://github.com/jwodder))

#### 🏠 Internal

- Move testing requirements to a "test" extra [#63](https://github.com/datalad/datalad-fuse/pull/63) ([@jwodder](https://github.com/jwodder))
- Remove tools/ [#64](https://github.com/datalad/datalad-fuse/pull/64) ([@jwodder](https://github.com/jwodder))
- Remove unused Appveyor configuration [#44](https://github.com/datalad/datalad-fuse/pull/44) ([@yarikoptic](https://github.com/yarikoptic))
- Set up auto [#42](https://github.com/datalad/datalad-fuse/pull/42) ([@jwodder](https://github.com/jwodder))

#### 🧪 Tests

- Assert that `datalad fusefs` test processes terminate quickly [#67](https://github.com/datalad/datalad-fuse/pull/67) ([@jwodder](https://github.com/jwodder))
- Use `coverage` directly instead of `pytest-cov` [#65](https://github.com/datalad/datalad-fuse/pull/65) ([@jwodder](https://github.com/jwodder))
- Factor out common test code for running `datalad fusefs` [#61](https://github.com/datalad/datalad-fuse/pull/61) ([@jwodder](https://github.com/jwodder))

#### Authors: 2

- John T. Wodder II ([@jwodder](https://github.com/jwodder))
- Yaroslav Halchenko ([@yarikoptic](https://github.com/yarikoptic))

---

# 0.1.0 (2022-01-04)

Initial release
