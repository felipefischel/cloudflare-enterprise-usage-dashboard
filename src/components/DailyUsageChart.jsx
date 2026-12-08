import React, { useMemo } from 'react';
import {
  ComposedChart,
  Bar,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  ReferenceLine,
} from 'recharts';
import { formatNumber } from '../utils/formatters';

const MONTH_ABBREVS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

// Dates are UTC calendar days ('YYYY-MM-DD'); format without Date() to avoid timezone shifts.
const dayLabel = (ymd) => {
  const [, m, d] = ymd.split('-');
  return `${MONTH_ABBREVS[parseInt(m, 10) - 1]} ${parseInt(d, 10)}`;
};

const daysInMonth = (ymd) => {
  const [y, m] = ymd.split('-').map(Number);
  return new Date(Date.UTC(y, m, 0)).getUTCDate();
};

/**
 * Build chart rows for a counter metric:
 *  value     – usage on that day
 *  cum       – month-to-date running total
 *  projected – linear projection of the running total to month end (current month only)
 */
function buildCounterRows(series, dataKey, project) {
  let cum = 0;
  const rows = series.map(r => {
    cum += r[dataKey] || 0;
    return { date: r.date, value: r[dataKey] || 0, cum };
  });
  if (!project || rows.length === 0) return rows;

  // Exclude today (partial) from the run-rate unless it is the only day.
  const complete = rows.length > 1 ? rows.slice(0, -1) : rows;
  const rate = complete.reduce((s, r) => s + r.value, 0) / complete.length;
  const total = daysInMonth(rows[0].date);
  const [y, m] = rows[0].date.split('-');
  const last = rows[rows.length - 1];
  last.projected = last.cum;
  const actualDays = rows.length;
  for (let d = actualDays + 1; d <= total; d++) {
    rows.push({ date: `${y}-${m}-${String(d).padStart(2, '0')}`, projected: last.cum + rate * (d - actualDays) });
  }
  return rows;
}

function DailyUsageChart({ series, dataKey, kind = 'counter', threshold, color, formatter, yAxisLabel, isCurrentMonth }) {
  const fmt = formatter || formatNumber;
  const isCounter = kind !== 'gauge';

  const rows = useMemo(() => {
    if (!series?.length) return [];
    if (isCounter) return buildCounterRows(series, dataKey, isCurrentMonth);
    return series.map(r => ({ date: r.date, value: r[dataKey] }));
  }, [series, dataKey, isCounter, isCurrentMonth]);

  if (rows.length === 0) return <p className="text-sm text-gray-500 py-8 text-center">No daily data</p>;

  const leftKey = isCounter ? 'cum' : 'value';
  const leftMax = Math.max(
    ...rows.map(r => Math.max(r[leftKey] || 0, r.projected || 0)),
    threshold || 0,
  ) * 1.1 || 1;

  const DailyTooltip = ({ active, payload, label }) => {
    if (!active || !payload?.length) return null;
    const p = payload[0].payload;
    return (
      <div className="bg-white border border-gray-200 rounded-lg shadow-lg p-3 text-sm">
        <p className="font-medium text-gray-900 mb-1">{dayLabel(label)}</p>
        {p.value != null && <p className="text-gray-600">{isCounter ? 'Daily' : 'Level'}: <span className="font-medium text-gray-900">{fmt(p.value)}</span></p>}
        {isCounter && p.cum != null && <p className="text-gray-600">Month to date: <span className="font-medium text-gray-900">{fmt(p.cum)}</span></p>}
        {isCounter && p.cum == null && p.projected != null && <p className="text-gray-600">Projected MTD: <span className="font-medium text-gray-900">{fmt(p.projected)}</span></p>}
        {threshold && (isCounter ? p.cum ?? p.projected : p.value) != null && (
          <p className="text-gray-500 text-xs mt-1">{(((isCounter ? (p.cum ?? p.projected) : p.value) / threshold) * 100).toFixed(1)}% of threshold</p>
        )}
      </div>
    );
  };

  const projectedTotal = rows[rows.length - 1]?.projected;

  return (
    <div>
      <ResponsiveContainer width="100%" height={240}>
        <ComposedChart data={rows} margin={{ top: 5, right: 10, left: 10, bottom: 0 }}>
          <CartesianGrid strokeDasharray="3 3" stroke="#e5e7eb" />
          <XAxis dataKey="date" tickFormatter={dayLabel} stroke="#6b7280" style={{ fontSize: '11px' }} minTickGap={12} />
          <YAxis
            yAxisId="left"
            domain={[0, leftMax]}
            tickFormatter={fmt}
            stroke="#6b7280"
            style={{ fontSize: '11px' }}
            label={{ value: isCounter ? `${yAxisLabel || 'Usage'} (MTD)` : (yAxisLabel || 'Usage'), angle: -90, position: 'left', offset: 0, style: { fontSize: '10px', fill: '#6b7280', textAnchor: 'middle' } }}
          />
          {isCounter && (
            <YAxis
              yAxisId="right"
              orientation="right"
              tickFormatter={fmt}
              stroke="#9ca3af"
              style={{ fontSize: '11px' }}
              label={{ value: 'Daily', angle: 90, position: 'right', offset: 0, style: { fontSize: '10px', fill: '#9ca3af', textAnchor: 'middle' } }}
            />
          )}
          <Tooltip content={<DailyTooltip />} />
          {threshold && <ReferenceLine yAxisId="left" y={threshold} stroke="#4b5563" strokeDasharray="5 5" strokeWidth={2} />}
          {isCounter && <Bar yAxisId="right" dataKey="value" fill={color} fillOpacity={0.35} radius={[2, 2, 0, 0]} />}
          {isCounter && isCurrentMonth && (
            <Line yAxisId="left" type="linear" dataKey="projected" stroke={color} strokeOpacity={0.6} strokeDasharray="4 4" strokeWidth={2} dot={false} connectNulls />
          )}
          <Line yAxisId="left" type="monotone" dataKey={leftKey} stroke={color} strokeWidth={2.5} dot={false} connectNulls={!isCounter} />
        </ComposedChart>
      </ResponsiveContainer>
      <div className="mt-2 flex flex-wrap items-center justify-center gap-x-5 gap-y-1 text-xs text-gray-600">
        {isCounter ? (
          <>
            <span className="flex items-center gap-1.5"><span className="w-5 border-t-2" style={{ borderColor: color }} />Month to date</span>
            <span className="flex items-center gap-1.5"><span className="w-3 h-3 rounded-sm" style={{ backgroundColor: color, opacity: 0.35 }} />Daily</span>
            {isCurrentMonth && projectedTotal != null && (
              <span className="flex items-center gap-1.5"><span className="w-5 border-t-2 border-dashed" style={{ borderColor: color }} />Projected ({fmt(projectedTotal)})</span>
            )}
          </>
        ) : (
          <span className="flex items-center gap-1.5"><span className="w-5 border-t-2" style={{ borderColor: color }} />Daily level</span>
        )}
        {threshold && <span className="flex items-center gap-1.5"><span className="w-5 border-t-2 border-dashed border-gray-600" />Threshold</span>}
      </div>
    </div>
  );
}

export default DailyUsageChart;
