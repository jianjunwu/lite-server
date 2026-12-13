import { useMemo } from 'react';
import { Alert, Button, Col, Empty, Row, Typography } from 'antd';
import { useQueries } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { apiFetch } from '../api/client';
import { useInstances } from '../api/hooks';
import type { AlertsResponse, HealthSummary, ServerInfo, TimelineAllResponse } from '../api/types';
import { statusKind } from '../components/StatusBadge';
import { InstanceCard } from '../components/InstanceCard';
import { EChart } from '../components/EChart';
import { PageHero, Reveal } from '../components/PageHero';
import { QueryError } from '../components/QueryError';
import { StatNum } from '../components/StatNum';
import { STATUS_COLORS, TYPE } from '../theme';
import { SPACE } from '../tokens';
import { useNeutrals } from '../context/ThemeModeContext';
import { formatMs, formatNumber } from '../components/format';

// Asymmetric card rhythm: wide/narrow alternating pairs.
const CARD_SPANS = [14, 10, 10, 14];

// Poll healthy instances briskly; back off when one is down so a dead
// backend does not spam a failed request every 10s.
const pollMs = (query: { state: { status: string } }) => (query.state.status === 'error' ? 30_000 : 10_000);

export function OverviewPage() {
  const { t } = useTranslation();
  const neutrals = useNeutrals();
  const instancesQuery = useInstances();
  const instances = useMemo(() => instancesQuery.data?.instances ?? [], [instancesQuery.data]);

  const healthQueries = useQueries({
    queries: instances.map((i) => ({
      queryKey: [i.id, 'health'],
      queryFn: () => apiFetch<HealthSummary>(i.id, '/health'),
      retry: 0,
      refetchInterval: pollMs,
    })),
  });
  const infoQueries = useQueries({
    queries: instances.map((i) => ({
      queryKey: [i.id, 'info'],
      queryFn: () => apiFetch<ServerInfo>(i.id, '/info'),
      retry: 0,
    })),
  });
  const timelineQueries = useQueries({
    queries: instances.map((i) => ({
      queryKey: [i.id, 'timeline'],
      queryFn: () => apiFetch<TimelineAllResponse>(i.id, '/metrics/timeline'),
      retry: 0,
      refetchInterval: pollMs,
    })),
  });
  const alertsQueries = useQueries({
    queries: instances.map((i) => ({
      queryKey: [i.id, 'alerts'],
      queryFn: () => apiFetch<AlertsResponse>(i.id, '/metrics/alerts'),
      retry: 0,
      refetchInterval: pollMs,
    })),
  });

  const loading = instancesQuery.isLoading;

  const { statusCounts, totalVersions, modelCount, workerCount, fleetQps, fleetP99, sparkline, activeAlerts, unreachable } = useMemo(() => {
    const counts: Record<string, number> = { ready: 0, loading: 0, warning: 0, error: 0, offline: 0 };
    let versions = 0;
    let models = 0;
    let workers = 0;
    let qps = 0;
    let p99 = 0;
    let alerts = 0;
    let down = 0;
    const buckets = new Map<number, number>();

    healthQueries.forEach((q) => {
      if (q.isError) down += 1;
      q.data?.models.forEach((m) => {
        models += 1;
        m.versions.forEach((v) => {
          counts[statusKind(v.status)] += 1;
          versions += 1;
          workers += v.workers;
        });
      });
    });
    timelineQueries.forEach((q) => {
      q.data?.snapshots.forEach((s) => {
        const latest = s.entries[s.entries.length - 1];
        if (latest) {
          qps += latest.qps;
          p99 = Math.max(p99, latest.p99_ms);
        }
        s.entries.forEach((e) => {
          const bucket = Math.round(e.timestamp / 10) * 10;
          buckets.set(bucket, (buckets.get(bucket) ?? 0) + e.qps);
        });
      });
    });
    alertsQueries.forEach((q) => {
      alerts += q.data?.alerts.length ?? 0;
    });
    const line = [...buckets.entries()].sort((a, b) => a[0] - b[0]).map(([ts, v]) => [ts * 1000, v]);
    return {
      statusCounts: counts,
      totalVersions: versions,
      modelCount: models,
      workerCount: workers,
      fleetQps: qps,
      fleetP99: p99,
      sparkline: line,
      activeAlerts: alerts,
      unreachable: down,
    };
  }, [healthQueries, timelineQueries, alertsQueries]);

  if (!loading && instancesQuery.isError) {
    return (
      <QueryError error={instancesQuery.error} onRetry={() => instancesQuery.refetch()} />
    );
  }

  if (!loading && instances.length === 0) {
    return (
      <Empty
        description={
          <>
            <Typography.Title level={4}>{t('overview.noInstances')}</Typography.Title>
            <Typography.Text type="secondary">{t('overview.noInstancesHint')}</Typography.Text>
          </>
        }
      />
    );
  }

  const degraded = totalVersions - statusCounts.ready;
  const checking = totalVersions === 0 && healthQueries.some((q) => q.isLoading);
  // When every instance is down the version counts are unknown, not zero —
  // the hero must say so instead of claiming "All 0 versions ready".
  const allDown = !checking && instances.length > 0 && unreachable === instances.length;
  // A failed metrics poll means "unknown", not zero: keep the hero numerals
  // honest and explain the gap instead of folding errors into 0.
  const timelineUnavailable = !loading && instances.length > 0 && timelineQueries.some((q) => q.isError);
  const alertsUnavailable = !loading && instances.length > 0 && alertsQueries.some((q) => q.isError);
  const retryMetrics = () => {
    timelineQueries.forEach((q) => {
      if (q.isError) void q.refetch();
    });
    alertsQueries.forEach((q) => {
      if (q.isError) void q.refetch();
    });
  };

  // The hero statement IS the monitoring conclusion: quiet good
  // news when all is well, colored when something needs attention.
  const tone = checking
    ? 'ink'
    : allDown
      ? 'error'
      : statusCounts.error > 0
        ? 'error'
        : degraded > 0
          ? 'warning'
          : 'ink';
  const statement = checking
    ? t('overview.stmtChecking')
    : allDown
      ? t('overview.stmtUnreachable')
      : statusCounts.error > 0
        ? t('overview.stmtDown', { count: statusCounts.error })
        : degraded > 0
          ? t('overview.stmtAttention', { count: degraded })
          : t('overview.stmtAllReady', { versions: totalVersions });
  const subline = [
    t('overview.acrossInstances', { count: instances.length }),
    unreachable > 0 ? t('overview.unreachableCount', { count: unreachable }) : null,
  ]
    .filter(Boolean)
    .join(' · ');

  const donutOption = {
    tooltip: { trigger: 'item' as const },
    legend: { bottom: 0, textStyle: { fontSize: TYPE.eyebrow } },
    series: [
      {
        type: 'pie' as const,
        radius: ['55%', '80%'],
        label: { show: false },
        data: (['ready', 'loading', 'warning', 'error', 'offline'] as const)
          .filter((k) => statusCounts[k] > 0)
          .map((k) => ({
            name: k,
            value: statusCounts[k],
            itemStyle: {
              color: STATUS_COLORS[k],
              // Quiet rule: healthy slices recede, anomalies pop.
              opacity: k === 'ready' ? 0.35 : 1,
            },
          })),
      },
    ],
  };

  const sparkOption = {
    grid: { left: 0, right: 0, top: 4, bottom: 0 },
    xAxis: { type: 'time' as const, show: false },
    yAxis: { type: 'value' as const, show: false },
    series: [
      {
        type: 'line' as const,
        showSymbol: false,
        lineStyle: { width: 1.5, color: STATUS_COLORS.loading },
        areaStyle: { color: STATUS_COLORS.loading, opacity: 0.08 },
        data: sparkline,
      },
    ],
  };

  return (
    <div>
      <PageHero
        eyebrow={t('overview.title')}
        live
        liveState={allDown ? 'offline' : 'live'}
        statement={statement}
        tone={tone}
        subline={subline}
      />

      {(timelineUnavailable || alertsUnavailable) && (
        <Alert
          type="warning"
          showIcon
          style={{ marginBottom: SPACE[5] }}
          message={t('overview.partialUnavailable')}
          action={
            <Button size="small" onClick={retryMetrics}>
              {t('common.retry')}
            </Button>
          }
        />
      )}

      <Reveal order={1}>
        <div
          style={{
            display: 'flex',
            gap: SPACE[7],
            rowGap: SPACE[5],
            flexWrap: 'wrap',
            alignItems: 'flex-start',
            marginBottom: SPACE[8],
          }}
        >
          {/* Live group: hero numerals stay the focus. */}
          <StatNum label={t('overview.fleetQps')} value={timelineUnavailable ? '-' : formatNumber(fleetQps)}>
            <EChart option={sparkOption} height={48} />
          </StatNum>
          <StatNum
            label={t('overview.fleetP99')}
            value={timelineUnavailable ? '-' : fleetP99 > 0 ? formatMs(fleetP99) : '-'}
          />
          <StatNum
            label={t('overview.fleetErrors')}
            value={alertsUnavailable ? '-' : activeAlerts}
            tone={!alertsUnavailable && activeAlerts > 0 ? 'error' : 'ink'}
          />
          <div
            style={{ width: 1, alignSelf: 'stretch', background: neutrals.border, margin: `0 ${SPACE[2]}px` }}
            aria-hidden
          />
          {/* Scale group: compact 32px numerals — fleet breadth, not live load. */}
          <StatNum compact label={t('overview.instances')} value={instances.length} />
          <StatNum compact label={t('overview.models')} value={modelCount} />
          <StatNum compact label={t('overview.versions')} value={totalVersions} />
          <StatNum compact label={t('overview.workers')} value={workerCount} />
          {degraded > 0 && totalVersions > 0 && (
            // Quiet rule: the donut only appears when there is something to say.
            <div style={{ width: 220 }}>
              <EChart option={donutOption} height={180} />
            </div>
          )}
        </div>
      </Reveal>

      <Reveal order={2}>
        <Typography.Title level={5} style={{ margin: 0, marginBottom: SPACE[4], fontSize: TYPE.cardTitle }}>
          {t('overview.instances')}
        </Typography.Title>
        <Row gutter={[SPACE[5], SPACE[5]]}>
          {instances.map((inst, idx) => (
            <Col xs={24} md={CARD_SPANS[idx % CARD_SPANS.length]} key={inst.id}>
              {/* Instance card — the whole card links into the detail. */}
              <InstanceCard
                inst={inst}
                health={healthQueries[idx].data}
                healthLoading={healthQueries[idx].isLoading}
                unreachable={healthQueries[idx].isError}
                info={infoQueries[idx].data}
              />
            </Col>
          ))}
        </Row>
      </Reveal>
    </div>
  );
}
