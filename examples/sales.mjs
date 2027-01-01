// Run `npm run demo` from the repository root.

import { Doris } from 'doris-typescript';

const db = await Doris.open();
try {
  await db.exec(`
    CREATE TABLE daily_sales (
      day DATE NOT NULL,
      store VARCHAR(24) NOT NULL,
      units BIGINT SUM,
      revenue DECIMAL(18,2) SUM
    ) AGGREGATE KEY(day, store)
    AUTO PARTITION BY RANGE(date_trunc(day, 'month')) ()
    DISTRIBUTED BY HASH(store) BUCKETS 4
    PROPERTIES ('replication_num' = '1');
  `);

  const batch = await db.streamLoad(
    'daily_sales',
    [
      { day: '2026-03-01', store: 'Oslo', units: 2, revenue: '10.25' },
      { day: '2026-03-01', store: 'Oslo', units: 1, revenue: '4.50' },
      { day: '2026-03-02', store: 'Kyoto', units: 2, revenue: '12.00' },
    ],
    { label: 'march_sales' },
  );
  if (batch.Status !== 'Success') throw new Error(batch.Message);

  const report = db.prepare(`
    SELECT store, SUM(units) AS units, SUM(revenue) AS revenue
    FROM daily_sales WHERE day >= ?
    GROUP BY store ORDER BY revenue DESC
  `);
  console.table((await report.query(['2026-03-01'])).rows);
  report.close();
} finally {
  await db.close();
}
