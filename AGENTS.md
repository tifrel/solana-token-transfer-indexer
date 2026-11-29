- Do not edit or create README.md unless told so.

## Engineering principles

- Prefer simplicity, correctness and maintainability over extensibility.
- Minimize the total amount of code required to solve the problem.
- Follow KISS, YAGNI and DRY, without introducing premature abstractions.
- Prefer concrete types and functions over traits, factories, managers and wrappers.
- Do not introduce abstractions for hypothetical future requirements.
- Reuse existing functionality before implementing anything new.
- Delete obsolete code instead of maintaining parallel implementations.
- Do not introduce configuration options unless explicitly required.
- Do not add dependencies when the standard library or existing dependencies suffice.
- Handle realistic failure modes. Do not add defensive branches for states excluded by existing invariants.
- Comments should explain why, not restate what the code does. Ideally, the code explains itself.
- Tests should verify meaningful behavior, invariants and edge cases rather than implementation details.
- Any rule here may be broken if and only if explicitly requested by the user.

### Rust-specific rules

- Prefer idiomatic, straightforward Rust.
- Avoid unnecessary traits, generics, lifetimes and newtypes.
- Avoid single-implementation traits unless required by an existing architectural boundary.
- Prefer existing error types and propagation mechanisms.
- Avoid unnecessary intermediate types, conversions and allocations.
- Use the type system to eliminate invalid states rather than repeatedly validating them.

### Before completing a task

Review the entire diff and remove:

- Unnecessary abstractions.
- Redundant logic.
- Unnecessary indirection.
- Dead code.
- Trivial comments.
- Unrequested functionality.

Every new type, function and module should have a concrete justification. Prefer the smallest complete implementation that satisfies the requirements, without sacrificing correctness or readability.
