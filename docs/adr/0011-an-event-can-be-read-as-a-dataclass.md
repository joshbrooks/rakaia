# ADR 0011 — An event can be read as a dataclass

- **Status:** Accepted (Josh, 2026-12-26: opt-in, standard library only, extra fields
  ignored). Built.
- **Date:** 2026-12-26
- **Deciders:** rakaia maintainers
- **Related:** [ADR 0002](./0002-framework-vs-protocol-server-boundary.md) (the core has
  no dependencies), [ADR 0004](./0004-handler-types-and-fold-order.md) (the kinds of
  handler), [ADR 0007](./0007-an-outcome-is-recorded-where-the-cursor-is-committed.md)
  (what a failure record may contain).

## Context

A handler is given an event as a dict. A misspelt key, or a number that arrived as text,
is found when the event is replayed, inside the handler, as a `KeyError` or as a wrong row.
A type checker cannot help, because nothing says what the dict holds.

## Decision

**1. A frozen dataclass can describe an event, and rakaia converts.** `decode_payload`
builds one from an event's dict and `encode_payload` turns one back. What one writes the
other reads back equal, microseconds and exact decimals included, apart from the cases under Consequences.

**2. It is opt-in.** Handlers that take a dict are unchanged and are not deprecated.

**3. Standard library only.** Fields may be `str`, `int`, `float`, `bool`, `Decimal`,
`datetime`, `date`, `UUID`, an enum of text or whole numbers, another frozen dataclass,
`tuple[T, ...]`, `dict[str, T]` and `T | None`. Any other type is refused when the class is
checked, not when an event arrives.

**4. A field the class does not name is ignored.** A producer can add a field without
breaking every reader. The cost is that a renamed field is noticed only if the class
requires the old one, so give a field a default only where leaving it out is normal.

**5. A missing field or a wrong type is an error, and nothing is guessed.** Text is not
turned into a number, a `bool` is not an `int`, and a date alone is not a date and time.
Two things are accepted because stored events hold both: a `Decimal` may be text or a
number, and a `float` may be a whole number.

**6. The error names the field and never the value.** `PayloadMismatchError` says
`Order.lines[2].price: expected a decimal, as text or a number, got bool`. Its reason code
is `payload_mismatch`. Events carry personal data, and an error ends up in logs.

**7. It is not a new kind of registration.** ADR 0004's kinds of handler stay as they are;
this changes what a handler is given, not when it runs or in what order. A handler names
its class with `payload_type=`. Upcasting and routing happen first, on the dict, so two
versions of a handler can declare different classes, and the class describes the newest
shape of the event.

**8. An edit to the class is drift.** The handler's body need never name the class, so
without this a renamed field would go unnoticed. The fingerprint of a handler with a
`payload_type` covers, for the class and every dataclass and enum inside it: the source,
the parents, the type each field resolves to, the value of each enum member, plain
defaults, and what `__post_init__` calls. It does not follow what other methods and
properties call, or a constant held in a class attribute that is not a field, and an installed package's class counts by name only, as elsewhere in
drift detection. A default that is itself an object warns at registration.

## Alternatives considered

- **pydantic or attrs.** Both do more, and either would be the core's first dependency. An
  app can still use one inside a handler that takes a dict.
- **Refuse unknown fields.** It catches a renamed field at once, but a producer could then
  add nothing without a matching release of every reader, and old events holding fields
  since dropped could not be replayed.
- **`TypedDict`.** It helps a type checker and checks nothing when the event arrives.

## Consequences

- Writing an instance stores the fields of its class and nothing else, so a class that is
  appended must include the field its handlers route on.
- The conversion runs before the handler does. A handler that skips events with an `if`
  in its body cannot declare a class on a stream of mixed events; route with `match_field`.
- A timezone is kept as its offset, so a `ZoneInfo` name does not survive a round trip.
  In the hour a clock changes, Python calls the two times unequal though they are the same
  instant.
- A whole number over 2^53 loses its last digits in a `float` field. Declare it `int`.
- A class that contains itself is read by recursion, so an event nested a few hundred
  levels deep raises `RecursionError`.
- `NaN` and infinity are refused, because JSON has no way to write them.
- A class defined inside a function cannot refer to other classes defined there by name.
- `django_rakaia.event_message` has its own `encode_payload` and `decode_payload`, which
  move bytes in and out of a database column. They are not exported from `django_rakaia`.
