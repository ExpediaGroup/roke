---
name: Feature proposal
about: Propose a new kernel primitive, bound, record, or seam
title: 'feat: '
labels: ['enhancement']
---

Before proposing a feature, check [`docs/identity.md`](../../docs/identity.md),
[`docs/non-goals.md`](../../docs/non-goals.md), and [`docs/axioms.md`](../../docs/axioms.md).
Most integrations, policies, and strategies belong **on** Roke rather than **in** it.

## Problem

What concrete problem cannot be solved cleanly on Roke's existing public surface?

## Proposed shape

What primitive, seam, or contract change are you proposing?

## Why existing seams are not enough (Axiom 9)

Why can't this be expressed with an existing hook (`aroundModelCall`, `aroundActionCall`,
`beforeActionExecution`, etc.), guard, `Model`, or `RecordStore`?
