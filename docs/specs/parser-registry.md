# Parser registry

Chooses the parser for a detected Claude export structure. Normalization starts only when one versioned
parser declares support.

## Declarations

A parser declares its identifier, version, acquisition modes, schema identifiers and capabilities. A
declaration implies nothing about another schema or a capability it does not list. The same identifier and
version cannot be registered twice.

## Automatic selection

Import selects a parser only when exactly one declaration matches the acquisition mode and schema identifier
and covers every requested capability. It never picks by order or by nearest version. No parser runs after
any of these typed outcomes:

- unsupported schema: no declaration matches the detected identifier and mode;
- unsupported capability: the matching parser lacks one that was requested;
- ambiguous: more than one declaration matches. Extra versions registered for operators do not change this.

## Parsers that stream

The [Claude consumer export](claude-consumer-export.md) parser is declared here and selected like any other, but
it has no executor over a whole document, because it reads one record at a time. The import worker calls it. A
reparse needs a newer version, and there is none; the first one must stream as well.

## Exact lookup for operators

- An exact name and version resolves to that one executable parser, or to nothing when its declaration does
  not match the inspected evidence. It uses no automatic selection.
- The compatible versions of an archive are listed once each, in declared version order, whatever the
  registration order.

Tests: `crates/claude-archive/tests/parser_registry.rs`.
