import { memo, useEffect, useMemo, useState, type ReactNode } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Check, CircleAlert, Ellipsis, RefreshCw, Trash2, X } from "lucide-react";
import { toast } from "sonner";
import { apiDelete, apiGet, errorMessage, queryString } from "../lib/api";
import { useProviderFilter, type ProviderFilterValue } from "../lib/provider-context";
import { providerInfo } from "../lib/providers";
import type { AdminLog, KeyListResponse } from "../lib/types";
import { cn } from "../lib/cn";
import { billingLabel, chargeLabel } from "../lib/labels";
import {
  formatContext,
  formatDuration,
  formatNumber,
  formatTokenCount,
} from "../lib/format";
import { Button } from "../components/ui/button";
import { ConfirmDialog, EmptyState, PageHeader } from "../components/patterns";
import { KeyValueList } from "../components/ui/key-value-list";
import {
  Dialog,
  DialogDescription,
  DialogHeader,
  DialogTitle,
  SheetContent,
} from "../components/ui/dialog";
import { Hint } from "../components/ui/hint";
import { IconAction } from "../components/ui/icon-action";
import { Input } from "../components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "../components/ui/select";
import { TableSkeleton } from "../components/ui/skeleton";
import { ProviderFilter } from "../components/patterns/provider-filter";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../components/ui/table";

type LogResponse = { items: AdminLog[]; total: number; limit: number; offset: number };
const PAGE_SIZES = [10, 20, 50, 100, 200] as const;
const COLUMN_WIDTHS = ["13%", "9%", "6%", "10%", "11%", "8%", "6%", "6%", "6%", "6%", "10%", "5%", "4%"];
const COLUMN_LABELS = [
  "时间",
  "密钥",
  "IP",
  "账号",
  "模型",
  "思考等级",
  "首字",
  "耗时",
  "积分",
  "缓存",
  "输入/输出",
  "原生工具",
  "更多",
];
const LOG_COLUMNS = COLUMN_LABELS.map((label, index) => ({
  label,
  width: COLUMN_WIDTHS[index],
}));

function cacheRate(log: AdminLog): { rate: number; estimated: boolean } | null {
  // 账单还没回查、也没有命中 token 时，命中率是未知而不是 0；输入为 0 同样没有命中率。
  if (!log.prompt_tokens || (log.billing_type === "unknown" && !log.cached_tokens)) {
    return null;
  }
  return {
    rate: (log.cached_tokens / log.prompt_tokens) * 100,
    estimated: log.billing_type === "estimated" && log.provider !== "xhx",
  };
}

type ContextMark = { tone: "success" | "warning"; label: string; icon: boolean };

// 上下文状态三态：裁切优先（黄），其次压缩按来源区分上游压缩/网关压缩（绿）；旧日志只有 context_compacted 时按上游压缩。
function contextMark(log: AdminLog): ContextMark | null {
  if (log.context_trimmed) {
    return { tone: "warning", label: "请求体限制裁切（网关裁切）", icon: true };
  }
  if (log.context_compacted) {
    return {
      tone: "success",
      label: log.context_gateway_compacted
        ? "上下文已压缩（网关压缩）"
        : "上下文已被压缩（上游压缩）",
      icon: true,
    };
  }
  return null;
}

function contextMarkClass(mark: ContextMark | null): string | undefined {
  if (!mark) return undefined;
  return mark.tone === "warning"
    ? "font-medium text-warning"
    : "font-medium text-success";
}

function logTime(seconds: number): string {
  if (!seconds) return "—";
  const date = new Date(seconds * 1000);
  const pad = (value: number) => String(value).padStart(2, "0");
  return `${date.getFullYear()}年${pad(date.getMonth() + 1)}月${pad(date.getDate())}日 ${pad(
    date.getHours(),
  )}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

const LogRow = memo(function LogRow({
  log,
  keyName,
  showNativeTools,
  onSelect,
}: {
  log: AdminLog;
  keyName: string | undefined;
  showNativeTools: boolean;
  onSelect: (log: AdminLog) => void;
}) {
  const mark = contextMark(log);
  return (
    <TableRow>
      <TableCell className="text-center text-xs text-muted">{logTime(log.time)}</TableCell>
      <TableCell className="truncate text-center text-xs">
        {keyName || log.key_id || "本机"}
      </TableCell>
      <TableCell className="truncate text-center font-mono text-[11px] text-muted">
        {log.ip || "—"}
      </TableCell>
      <TableCell className="truncate text-center text-xs">
        {log.account_label || log.account_id || "—"}
      </TableCell>
      <TableCell className="truncate text-center text-xs">{log.model || "—"}</TableCell>
      <TableCell className="text-center text-xs">{log.reasoning_effort || "—"}</TableCell>
      <TableCell className="text-center text-xs">{formatDuration(log.first_token_ms)}</TableCell>
      <TableCell className="text-center text-xs">{formatDuration(log.total_ms)}</TableCell>
      <TableCell className="text-center text-xs">
        {log.credits === null || log.credits === undefined
          ? "—"
          : `${log.billing_type === "estimated" ? "≈ " : ""}${formatNumber(log.credits)}`}
      </TableCell>
      <TableCell className="text-center text-xs">
        {(() => {
          const cache = cacheRate(log);
          if (!cache) return <span className="text-muted">—</span>;
          return (
            <span
              className={
                cache.rate < 90 ? "text-warning" : "text-muted"
              }
            >
              {cache.estimated ? "≈ " : ""}
              {cache.rate.toFixed(1)}%
            </span>
          );
        })()}
      </TableCell>
      <TableCell className="text-center text-xs">
        <Hint label={mark?.label}>
          <span className="inline-flex items-center justify-center gap-1 align-middle whitespace-nowrap">
            <span
              className={cn(
                "inline-flex items-center gap-1",
                contextMarkClass(mark),
              )}
            >
              {mark?.icon ? (
                <CircleAlert
                  className="h-3.5 w-3.5 shrink-0"
                  aria-label={mark.label}
                />
              ) : null}
              {formatTokenCount(log.prompt_tokens)}
            </span>
            <span>/ {formatTokenCount(log.completion_tokens)}</span>
          </span>
        </Hint>
      </TableCell>
      {showNativeTools ? (
        <TableCell className="text-center">
          {(() => {
            // 绿勾=原生工具已使用；黄叉=声明了工具但回退到文本桥；
            // 灰叉=本轮没有工具调用。旧日志没有 transport，按原生算。
            const nativeUsed =
              log.tool_calls > 0 &&
              (!log.transport || log.transport === "native");
            const fellBack =
              !nativeUsed &&
              log.tools_used &&
              (log.transport === "raw" || log.transport === "web");
            if (nativeUsed) {
              return (
                <Check
                  className="mx-auto h-4 w-4 text-success"
                  aria-label="原生工具已使用"
                />
              );
            }
            return (
              <X
                className={cn(
                  "mx-auto h-3.5 w-3.5",
                  fellBack ? "text-warning" : "text-muted/50",
                )}
                aria-label={fellBack ? "回退文本通道" : "没有使用工具"}
              />
            );
          })()}
        </TableCell>
      ) : null}
      <TableCell className="text-center">
        <IconAction label="更多" onClick={() => onSelect(log)}>
          <Ellipsis className="h-4 w-4" />
        </IconAction>
      </TableCell>
    </TableRow>
  );
});

export function LogsPage() {
  return <TraeLogsPage />;
}

function TraeLogsPage() {
  const queryClient = useQueryClient();
  const { provider } = useProviderFilter();
  const [logProvider, setLogProvider] = useState<ProviderFilterValue>(provider);
  useEffect(() => {
    setLogProvider(provider);
  }, [provider]);
  const [range, setRange] = useState("1d");
  const [keyFilter, setKeyFilter] = useState("all");
  const [status, setStatus] = useState("all");
  const [chargeType, setChargeType] = useState("text");
  const [model, setModel] = useState("");
  const [ip, setIp] = useState("");
  const [offset, setOffset] = useState(0);
  const [pageSize, setPageSize] = useState(50);
  const [pendingClear, setPendingClear] = useState(false);
  const [clearOpen, setClearOpen] = useState(false);
  const [manualRefreshing, setManualRefreshing] = useState(false);
  const [selectedLog, setSelectedLog] = useState<AdminLog | null>(null);
  // 只有 Trae 区分原生工具/文本桥通道；小浣熊与 Buddy 不展示该列。
  const showNativeTools = logProvider === "trae";
  const selectedLogMark = selectedLog ? contextMark(selectedLog) : null;
  const columns = useMemo(
    () =>
      showNativeTools
        ? LOG_COLUMNS
        : LOG_COLUMNS.filter((column) => column.label !== "原生工具"),
    [showNativeTools],
  );

  const logsQuery = useQuery({
    queryKey: ["admin", "logs", logProvider, range, keyFilter, status, chargeType, model, ip, offset, pageSize],
    queryFn: () =>
      apiGet<LogResponse>(
        `/${logProvider}/logs${queryString({
          range,
          limit: pageSize,
          offset,
          key: keyFilter !== "all" ? keyFilter : undefined,
          model: model || undefined,
          ip: ip || undefined,
          errors: status === "error" ? "true" : undefined,
          success: status === "success" ? "true" : undefined,
          charge_type: chargeType,
        })}`,
      ),
    refetchInterval: 500,
  });
  const keysQuery = useQuery({
    queryKey: ["admin", "keys"],
    queryFn: () => apiGet<KeyListResponse>("/keys"),
    refetchInterval: 30_000,
  });
  const keyNames = useMemo(
    () => new Map((keysQuery.data?.keys ?? []).map((key) => [key.id, key.name])),
    [keysQuery.data?.keys],
  );

  const logs = logsQuery.data?.items ?? [];
  const total = logsQuery.data?.total ?? 0;
  const pageCount = Math.max(1, Math.ceil(total / pageSize));
  const page = Math.floor(offset / pageSize) + 1;

  async function refreshNow() {
    setManualRefreshing(true);
    try {
      await logsQuery.refetch();
    } finally {
      setManualRefreshing(false);
    }
  }

  async function clearLogs() {
    setPendingClear(true);
    try {
      await apiDelete(`/${logProvider}/logs`);
      toast.success("日志已清空");
      queryClient.invalidateQueries({ queryKey: ["admin", "logs"] });
      queryClient.invalidateQueries({ queryKey: ["admin", "metrics"] });
      setClearOpen(false);
    } catch (error) {
      toast.error(errorMessage(error, "清空失败"));
    } finally {
      setPendingClear(false);
    }
  }

  return (
    <>
      <PageHeader
        title="日志"
        description={`${providerInfo(logProvider).label} 后端请求日志，0.5 秒自动刷新`}
        actions={
          <>
            <Button
              variant="outline"
              disabled={manualRefreshing}
              onClick={refreshNow}
            >
              <RefreshCw
                className={cn("h-4 w-4", manualRefreshing && "animate-spin")}
              />
              刷新日志
            </Button>
            <Button
              variant="outline"
              disabled={pendingClear}
              onClick={() => setClearOpen(true)}
            >
              <Trash2 className="h-4 w-4" />
              {pendingClear ? "清空中…" : "清空日志"}
            </Button>
            <Select
              value={String(pageSize)}
              onValueChange={(value) => {
                setPageSize(Number(value));
                setOffset(0);
              }}
            >
              <SelectTrigger className="w-28" aria-label="每页条数">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {PAGE_SIZES.map((size) => (
                  <SelectItem key={size} value={String(size)}>
                    {size} 条/页
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </>
        }
      />

      <div className="mb-4 flex flex-wrap items-center gap-3">
        <ProviderFilter value={logProvider} onChange={setLogProvider} ariaLabel="日志后端" />
        <Select value={range} onValueChange={(value) => { setRange(value); setOffset(0); }}>
          <SelectTrigger className="w-32" aria-label="时间范围">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="1d">近 1 天</SelectItem>
            <SelectItem value="7d">近 7 天</SelectItem>
            <SelectItem value="30d">近 30 天</SelectItem>
          </SelectContent>
        </Select>
        <Select value={keyFilter} onValueChange={(value) => { setKeyFilter(value); setOffset(0); }}>
          <SelectTrigger className="w-32" aria-label="密钥筛选">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="all">全部密钥</SelectItem>
            {(keysQuery.data?.keys ?? []).map((key) => (
              <SelectItem key={key.id} value={key.id}>
                {key.name || key.prefix}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <Select value={status} onValueChange={(value) => { setStatus(value); setOffset(0); }}>
          <SelectTrigger className="w-32" aria-label="状态筛选">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="all">全部状态</SelectItem>
            <SelectItem value="success">成功</SelectItem>
            <SelectItem value="error">失败</SelectItem>
          </SelectContent>
        </Select>
        <Select
          value={chargeType}
          onValueChange={(value) => {
            setChargeType(value);
            setOffset(0);
          }}
        >
          <SelectTrigger className="w-36" aria-label="扣费类型筛选">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="text">文本扣费</SelectItem>
            <SelectItem value="image">图片扣费</SelectItem>
            <SelectItem value="video">视频扣费</SelectItem>
          </SelectContent>
        </Select>
        <Input
          className="w-44"
          value={model}
          onChange={(event) => { setModel(event.target.value); setOffset(0); }}
          placeholder="模型"
          aria-label="按模型筛选"
        />
        <Input
          className="w-36"
          value={ip}
          onChange={(event) => { setIp(event.target.value); setOffset(0); }}
          placeholder="来源 IP"
          aria-label="按来源 IP 筛选"
        />
        <div className="ml-auto flex items-center gap-2 text-13 text-muted">
          <span>共 {total} 条</span>
          <Button
            variant="outline"
            disabled={offset === 0}
            onClick={() => setOffset(Math.max(0, offset - pageSize))}
          >
            上一页
          </Button>
          <span>
            第 {page} / {pageCount} 页
          </span>
          <Button
            variant="outline"
            disabled={offset + pageSize >= total}
            onClick={() => setOffset(offset + pageSize)}
          >
            下一页
          </Button>
        </div>
      </div>

      {logsQuery.isLoading ? (
        <TableSkeleton columns={columns.length} rows={8} />
      ) : logs.length === 0 ? (
        <EmptyState title="暂无日志" description="当前筛选条件下无日志。" />
      ) : (
        <div className="overflow-hidden rounded-card border border-border bg-card">
          <Table className="table-fixed [&_td]:py-2">
            <colgroup>
              {columns.map((column) => (
                <col key={column.label} style={{ width: column.width }} />
              ))}
            </colgroup>
            <TableHeader>
              <TableRow>
                {columns.map((column) => (
                  <TableHead key={column.label} className="text-center">
                    {column.label}
                  </TableHead>
                ))}
              </TableRow>
            </TableHeader>
            <TableBody>
              {logs.map((log) => (
                <LogRow
                  key={log.id}
                  log={log}
                  keyName={keyNames.get(log.key_id)}
                  showNativeTools={showNativeTools}
                  onSelect={setSelectedLog}
                />
              ))}
            </TableBody>
          </Table>
        </div>
      )}

      <Dialog
        open={Boolean(selectedLog)}
        onOpenChange={(open) => !open && setSelectedLog(null)}
      >
        <SheetContent>
          {selectedLog ? (
            <>
              <DialogHeader>
                <DialogTitle>请求详情</DialogTitle>
                <DialogDescription>{selectedLog.request_id}</DialogDescription>
              </DialogHeader>
              <KeyValueList
                className="mt-6"
                items={[
                  ["请求 ID", selectedLog.request_id || "—"],
                  ["时间", logTime(selectedLog.time)],
                  ["端点", selectedLog.endpoint || "—"],
                  ["密钥", keyNames.get(selectedLog.key_id) || selectedLog.key_id || "本机"],
                  ["来源 IP", selectedLog.ip || "—"],
                  ["账号", selectedLog.account_label || selectedLog.account_id || "—"],
                  ["模型", selectedLog.model || "—"],
                  ...(showNativeTools
                    ? ([
                        [
                          "原生工具",
                          selectedLog.tool_calls > 0 &&
                          (!selectedLog.transport || selectedLog.transport === "native")
                            ? `已使用（${selectedLog.tool_calls} 次）`
                            : selectedLog.transport === "raw" ||
                                selectedLog.transport === "web"
                              ? "回退文本通道"
                              : selectedLog.tool_calls > 0
                                ? `已使用（${selectedLog.tool_calls} 次）`
                                : "未使用",
                        ],
                      ] as [string, ReactNode][])
                    : []),
                  ["状态", String(selectedLog.status || "—")],
                  [
                    "工具参数截断",
                    selectedLog.truncated ? "是（调用已丢弃）" : "否",
                  ],
                  ["扣费类型", chargeLabel(selectedLog.charge_type)],
                  ["计费方式", billingLabel(selectedLog.billing_type)],
                  ["思考等级", selectedLog.reasoning_effort || "—"],
                  [
                    "上下文",
                    <Hint label={selectedLogMark?.label}>
                      <span className="inline-flex items-center gap-1 align-middle whitespace-nowrap">
                        <span
                          className={cn(
                            "inline-flex items-center gap-1",
                            contextMarkClass(selectedLogMark),
                          )}
                        >
                          {selectedLogMark?.icon ? (
                            <CircleAlert
                              className="h-3.5 w-3.5 shrink-0"
                              aria-label={selectedLogMark.label}
                            />
                          ) : null}
                          {formatTokenCount(selectedLog.prompt_tokens)}
                        </span>
                        {selectedLog.context_window
                          ? ` / ${formatContext(selectedLog.context_window)}`
                          : ""}
                      </span>
                    </Hint>,
                  ],
                  ["首字", formatDuration(selectedLog.first_token_ms)],
                  ["总耗时", formatDuration(selectedLog.total_ms)],
                  ["输入 Token", formatTokenCount(selectedLog.prompt_tokens)],
                  ["输出 Token", formatTokenCount(selectedLog.completion_tokens)],
                  [
                    "缓存命中率",
                    (() => {
                      const cache = cacheRate(selectedLog);
                      return cache
                        ? `${cache.estimated ? "≈ " : ""}${cache.rate.toFixed(1)}%`
                        : "—";
                    })(),
                  ],
                  [
                    "真实扣费",
                    selectedLog.credits === null ||
                    selectedLog.credits === undefined
                      ? "—"
                      : `${selectedLog.billing_type === "estimated" ? "≈ " : ""}${formatNumber(selectedLog.credits)}`,
                  ],
                  ["错误", selectedLog.error_code || "—"],
                ]}
              />
            </>
          ) : null}
        </SheetContent>
      </Dialog>
      <ConfirmDialog
        open={clearOpen}
        onOpenChange={setClearOpen}
        title="清空全部日志"
        description="将清空全部请求日志，此操作不可撤销。"
        confirmLabel="清空"
        danger
        pending={pendingClear}
        onConfirm={() => {
          void clearLogs();
        }}
      />
    </>
  );
}
