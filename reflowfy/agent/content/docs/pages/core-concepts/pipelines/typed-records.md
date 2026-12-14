# Typed Records

> Online: https://reflowfy.dev/core-concepts/pipelines/typed-records

Records are plain dicts. Reflowfy gives you names to annotate them with, and, if you opt in, checks
the real records against those annotations at runtime: one `TypedDict` then serves both the type
checker and a runtime guard against bad source data or a broken step.

## The record shape

Every built-in source (Elasticsearch, SQL, API, S3, mock) wraps each item it fetches as
`{"data": <item>}`. Keys a transformation adds live next to `data`, not inside it:

```python
{"data": {"order_id": "A-1", "amount": 120.0}, "tax": 24.0}
```

Records you hand over yourself are not wrapped: those a `PushPipeline` receives, and lists of
records returned from `define_jobs`.

## Type names

All are importable from `reflowfy`:

| Name | Meaning |
|---|---|
| `Record` | One record: `Dict[str, Any]`. |
| `Records` | A list of records: `List[Record]`. What hooks receive and steps return. |
| `TypedRecord[T]` | A record whose fetched item has a known shape: a `TypedDict` `{"data": T}`. |
| `Transformations` | What `define_transformations` returns. |
| `Destinations` | What `define_destination` returns: one destination, or a list. |

`Record` stays an open dict, so a step that adds any key type-checks. Use `TypedRecord` when you
want the type checker to know the keys:

```python
from typing import List

from typing_extensions import NotRequired, TypedDict

from reflowfy import RuntimeParams, TypedRecord, transformation


class Order(TypedDict):              # what the source returns
    order_id: str
    amount: float


class TaxedOrder(TypedRecord[Order]):   # the record after add_tax
    tax: NotRequired[float]


@transformation
def add_tax(records: List[TypedRecord[Order]], runtime_params: RuntimeParams) -> List[TaxedOrder]:
    return [
        {"data": r["data"], "tax": round(r["data"]["amount"] * 0.2, 2)}
        for r in records
    ]
```

The type checker now flags `r["data"]["amout"]`, or a step that forgets a key it promises.

## Checking records at runtime

Three opt-in pipeline attributes turn the same types into runtime checks:

```python
from reflowfy import AbstractPipeline, RuntimeParams, TypedRecord, console_destination, mock_source


class TypedRecordsPipeline(AbstractPipeline[RuntimeParams]):
    name = "typed_records"
    record_type = TypedRecord[Order]   # checked right after fetch
    on_invalid_record = "skip"         # "fail" (default) fails the job
    validate_steps = True              # check each step's output against its return annotation

    def define_source(self, runtime_params: RuntimeParams):
        return mock_source([
            {"order_id": "A-1", "amount": 120.0},
            {"order_id": "A-2"},               # no amount: skipped by record_type
        ])

    def define_transformations(self, records, runtime_params: RuntimeParams):
        return [add_tax]

    def define_destination(self, records, runtime_params: RuntimeParams):
        return console_destination()
```

| Attribute | Default | Effect |
|---|---|---|
| `record_type` | `None` | Type every fetched record must match, usually `TypedRecord[YourItem]`. |
| `on_invalid_record` | `"fail"` | What a record that does not match `record_type` does: `"fail"` fails the job, `"skip"` drops the record. |
| `validate_steps` | `False` | Check each transformation's output against the type it promises. |

### `record_type`: after fetch

The fetched records are checked before `define_transformations` is called, so the hooks and steps
only see records that match.

- `on_invalid_record = "fail"`: the job fails with `RecordValidationError`, for example
  `record 2 of 2 does not match TypedRecord[Order]: data.amount: missing`.
- `on_invalid_record = "skip"`: the bad records are dropped and the job goes on. Each drop is
  counted with a reason such as `invalid data.amount: missing`.

### `validate_steps`: after each step

Each step's output is checked against the record type it promises:

- a `@transformation` function's return annotation: `-> List[X]` (or `Tuple[X, ...]`);
- a per-record step's return annotation: `-> X | None` or `-> X | List[X] | None` read as `X`;
- for a `BaseTransformation` subclass, an `output_type` class attribute holding the record type
  (not a list of it):

```python
from reflowfy import BaseTransformation


class AddTax(BaseTransformation):
    name = "add_tax_cls"
    output_type = TaxedOrder

    def apply(self, records, runtime_params):
        ...
```

A step annotated `-> Records`, `-> List[Any]` or a plain `dict` type, or not annotated at all, is
not checked.

A mismatch here is a bug in the step, not bad data, so it **always** fails the job, whatever
`on_invalid_record` says. The error is a `StepOutputError` naming the step and the first bad
record: `Transformation 'add_tax' failed: returned record 1 of 1 does not match TaxedOrder: tax: missing`.

:::caution Subclassing `TypedRecord[...]` leaves `data` unchecked
A record type made by subclassing, such as `class TaxedOrder(TypedRecord[Order])` above, is fine
for the type checker, but at runtime its `data` key is **not** checked: a record without
`data.amount` passes both `record_type` and `validate_steps`. For a type that is checked at
runtime, write the shape out as a plain `TypedDict`, and test that a bad record is rejected:

```python
from typing_extensions import NotRequired, TypedDict


class TaxedOrder(TypedDict):
    data: Order
    tax: NotRequired[float]
```

`TypedRecord[Order]` itself (not subclassed) is checked in full.
:::

### Constraints

The check is pydantic's, so pydantic constraints work inside the item type:

```python
from typing import Literal

from pydantic import Field
from typing_extensions import Annotated, TypedDict


class Order(TypedDict):
    amount: Annotated[float, Field(ge=0)]
    currency: Literal["EUR", "USD"]
```

With `on_invalid_record = "skip"`, a negative amount is skipped as
`invalid data.amount: greater_than_equal` and an unknown currency as
`invalid data.currency: literal_error`.

### How strict the check is

- **Validate only.** Records are never converted or replaced. What passes is exactly what your
  code sees.
- **Strict types.** `"3.5"` is not a `float`; an `int` is accepted as a `float`.
- **Fetched values are JSON types.** Fetched records are made JSON-safe before the check. A `date`, a `datetime` or a `Decimal` from a source arrives as a string, so declare those fields as `str`. See [SQL source](../../sources/sql.md#configuration).
- **Extra keys are fine.** Keys the type does not declare do not fail the check.
- **No values in messages.** Errors and skip reasons name a field path and an error type
  (`data.items[].price: float_type`), never a record value, so they are safe to log and count.

## Where it shows up

| Outcome | Logs | Job stats | Metrics |
|---|---|---|---|
| Records skipped by `record_type` | `record_type skipped N records ('invalid data.amount: missing' xN)` | `records_skipped`, `record_skip_reasons` | `reflowfy_records_skipped_total{transformation="record_type"}` |
| Job failed by `record_type` | job failure | `error_type: RecordValidationError` | `reflowfy_jobs_failed_total{error_type="RecordValidationError"}` |
| Job failed by `validate_steps` | job failure | `error_type: StepOutputError` | `reflowfy_jobs_failed_total{error_type="StepOutputError"}` |

`reflowfy test` shows the check as a step named `record_type` with its time and skips. A
`RecordValidationError` is never retried by `job_retry`: the same bad data fails the same way every
time. See [Observability](../../operations/observability.md) and [Retries](../../operations/retries.md).

Try it with the example pipeline:

```bash
reflowfy test typed_records
```

## See also

- [Transformations](../transformations.md): writing steps
- [Skipping records and jobs](../skipping.md): `SkipRecord` and `SkipJob`
- [Pipeline Parameters](./pipeline-parameters.md): typing `runtime_params`
