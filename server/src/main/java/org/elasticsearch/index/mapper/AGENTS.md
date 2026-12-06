# Mappers (`org.elasticsearch.index.mapper`)

Guidance for coding agents changing field mappers. The repository-root `AGENTS.md` is authoritative for build, formatting, logging
and testing conventions; read it first. This file only covers what is specific to mappers.

## Storage compatibility index set

Serverless promises that an index keeps working, readable and writable, no matter how often the platform is upgraded underneath
it. The serverless repository (`elastic/elasticsearch-serverless`, private) checks this promise with `qa/storage-compatibility`:
one cluster is upgraded in place through every production release, and indices created by each release are read, written and
force-merged by every later release.

The indices it creates are declared as data in
`qa/storage-compatibility/src/javaRestTest/resources/storage-compatibility-index-set/` of that repository. The set only covers
what is listed there, so **a mapper change that is not represented there is not tested for compatibility**.

When you add or change any of the following, add the coverage in the serverless repository in a follow-up pull request and link it
from yours:

- a new field type, or a new mapper;
- a new mapper parameter, or a new value of an existing parameter that changes what is written to disk (`doc_values`, `index`,
  `store`, `index_options`, `subobjects`, `ignore_above`, `ignore_malformed`, normalizers, analyzers, multi-fields, quantization, ...);
- a new index mode, index setting or source mode (for example `columnar`, `logsdb_columnar`, `vectordb_columnar`,
  `index.mapping.source.mode`);
- a change to how an existing field is stored: doc values formats, codecs, synthetic source, or the columnar (`ColumNAR`) codec.

How to add the coverage:

- Add the field to a **new** index definition (a new directory and an entry in `index-set.json`), or extend a definition that is not
  published yet. **Never edit a published definition**: archived copies of it exist in every published history, and the harness
  writes and checks data they cannot satisfy. A pull request that does this fails `StorageCompatibilityIndexSetTests`. Changing a
  published definition needs a new content generation, which is about 30 hours of CI, so collect such changes.
- Group related fields in one index; every definition adds one index per release to a cluster that already holds hundreds.
- Give it seed documents, probe documents and searches with exact expected values. Strict columnar index modes only accept fields
  that can be rebuilt from doc values (no `store`, runtime fields, nested, geo or flattened fields), so they need their own indices.
- The index set is owned by the Storage Engine team (`@elastic/es-storage-engine`); the harness by Core/Infra.

## Compatibility rules that follow from this

- A mapper or parameter that was accepted in an index created by a released version must keep working in that index: it must open,
  search, accept writes and merge, even if you stop accepting it for new indices. Deprecate by rejecting it at index creation only.
- A release that can no longer create an index an earlier release could create fails the storage compatibility chain. If that is
  intended, say so in your pull request: the harness needs an explicit marker for it (see the serverless repository's
  `qa/storage-compatibility/README.md`).
- Do not rely on a new index version for the behaviour of existing indices: the chain upgrades in place and old indices keep their
  index version.
