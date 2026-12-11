// The kernel keeps no timing series of its own, so the examples time around the public calls.
import type { OpenOptions, OpenSession, SessionLog, SessionWriter } from '@expediagroup/roke';

export function fmtUs(us: number): string {
  return us >= 1000 ? `${(us / 1000).toFixed(2)} ms` : `${us.toFixed(0)} µs`;
}

export async function timed<T>(work: () => Promise<T>): Promise<{ value: T; us: number }> {
  const started = performance.now();
  const value = await work();

  return { value, us: (performance.now() - started) * 1000 };
}

/** The loop flushes mid-turn, so flushes are timed by wrapping the writer the harness is handed. */
export function timeFlushes(log: SessionLog): number[] {
  const series: number[] = [];
  const open = log.open.bind(log);
  const openNew = log.openNew.bind(log);

  function timedWriter(inner: SessionWriter): SessionWriter {
    return {
      ...inner,
      async flush(reason) {
        const started = performance.now();

        try {
          return await inner.flush(reason);
        }
        finally {
          series.push((performance.now() - started) * 1000);
        }
      },
    };
  }

  function timedOpen(opened: OpenSession): OpenSession {
    return { ...opened, writer: function () { return timedWriter(opened.writer()); } };
  }

  log.open = async function (sessionId: string, options?: OpenOptions): Promise<OpenSession | undefined> {
    const opened = await open(sessionId, options);

    return opened && timedOpen(opened);
  };

  log.openNew = async function (harnessId: string, ownerId: string, options?: OpenOptions): Promise<OpenSession> {
    return timedOpen(await openNew(harnessId, ownerId, options));
  };

  return series;
}

/** Times every turn-end save, a request's settlement included: a turn saves through its open, so the open is wrapped. */
export function timeSaves(log: SessionLog): number[] {
  const series: number[] = [];
  const open = log.open.bind(log);
  const openNew = log.openNew.bind(log);

  function timedOpen(opened: OpenSession): OpenSession {
    return {
      ...opened,
      async save(session, options) {
        const started = performance.now();

        try {
          return await opened.save(session, options);
        }
        finally {
          series.push((performance.now() - started) * 1000);
        }
      },
    };
  }

  log.open = async function (sessionId: string, options?: OpenOptions): Promise<OpenSession | undefined> {
    const opened = await open(sessionId, options);

    return opened && timedOpen(opened);
  };

  log.openNew = async function (harnessId: string, ownerId: string, options?: OpenOptions): Promise<OpenSession> {
    return timedOpen(await openNew(harnessId, ownerId, options));
  };

  return series;
}
