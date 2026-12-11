# Wire data

- **Non-null assertion on external data.** `payload.field!` from a model, an executable, or a request.
- **Unchecked cast on wire data.** `as Foo` on parsed JSON with no validation.
- **Unguarded `JSON.parse`** on input the kernel did not produce.
