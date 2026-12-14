export class ApiError extends Error {
  constructor(message: string, public readonly status: number, public readonly code: string, public readonly detail?: unknown) { super(message) }
}

interface RequestOptions { method?: string; body?: unknown; signal?: AbortSignal; timeout?: number }
export const TOKEN_KEY = 'etl.session'

export async function request<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const controller = new AbortController()
  const abort = () => controller.abort()
  options.signal?.addEventListener('abort', abort, { once: true })
  if (options.signal?.aborted) controller.abort()
  const timer = window.setTimeout(abort, options.timeout ?? 120_000)
  const token = sessionStorage.getItem(TOKEN_KEY)
  try {
    const response = await fetch(`/api/v1${path}`, {
      method: options.method ?? 'GET', signal: controller.signal,
      headers: { Accept: 'application/json', ...(options.body !== undefined ? { 'Content-Type': 'application/json' } : {}), ...(token ? { Authorization: `Bearer ${token}` } : {}) },
      ...(options.body !== undefined ? { body: JSON.stringify(options.body) } : {}),
    })
    const payload = response.status === 204 ? null : await response.json().catch(() => null)
    if (!response.ok) {
      if (response.status === 401 && token && !path.startsWith('/auth/')) window.dispatchEvent(new Event('etl:unauthorized'))
      const validation = Array.isArray(payload?.detail) ? payload.detail.map((item: { msg: string }) => item.msg).join('；') : ''
      throw new ApiError(payload?.message || validation || `请求失败（${response.status}）`, response.status, payload?.code || 'HTTP_ERROR', payload?.detail)
    }
    return payload as T
  } catch (error) {
    if (error instanceof ApiError) throw error
    if (controller.signal.aborted) {
      if (options.signal?.aborted) throw new DOMException('请求已取消', 'AbortError')
      throw new ApiError('请求超时。操作可能已被服务端受理，请刷新状态后再决定下一步。', 0, 'TIMEOUT')
    }
    throw new ApiError('无法连接服务，请检查后端地址与服务状态。', 0, 'NETWORK_ERROR')
  } finally {
    globalThis.clearTimeout(timer)
    options.signal?.removeEventListener('abort', abort)
  }
}

export function query(values: Record<string, string | number | undefined>) {
  return new URLSearchParams(Object.entries(values).filter(([, value]) => value !== undefined && value !== '').map(([key, value]) => [key, String(value)])).toString()
}

/**
 * 触发一次**带鉴权**的文件下载。
 *
 * 不用 `window.open(url)`：报告接口要求项目成员身份，而新窗口发出的请求带不上
 * `Authorization` 头——那会打开一个 401 的 JSON 页面，而不是下载文件。这里改用
 * `fetch` 把响应读成 Blob，再借一个临时 `<a download>` 落盘。文件名优先取服务端
 * 给的 `Content-Disposition`，取不到才回落到调用方给的兜底名。
 */
export async function download(path: string, fallbackName: string): Promise<void> {
  const token = sessionStorage.getItem(TOKEN_KEY)
  const response = await fetch(`/api/v1${path}`, {
    headers: token ? { Authorization: `Bearer ${token}` } : {},
  })
  if (!response.ok) {
    throw new ApiError(`导出失败（${response.status}）`, response.status, 'HTTP_ERROR')
  }
  const disposition = response.headers.get('content-disposition') ?? ''
  const filename = /filename="?([^";]+)"?/.exec(disposition)?.[1] || fallbackName
  const objectUrl = URL.createObjectURL(await response.blob())
  const link = document.createElement('a')
  link.href = objectUrl
  link.download = filename
  document.body.appendChild(link)
  link.click()
  link.remove()
  URL.revokeObjectURL(objectUrl)
}

export const errorMessage = (error: unknown) => error instanceof Error ? error.message : '操作未完成，请重试。'

export interface SseEventFrame { event: string; data: unknown }

/** 解析标准 \n\n 分隔的 SSE 缓冲区，返回完整帧与剩余未完整字节。 */
export function parseSseBuffer(buffer: string): { frames: SseEventFrame[]; rest: string } {
  const normalized = buffer.replace(/\r\n/g, '\n')
  const parts = normalized.split('\n\n')
  const rest = parts.pop() ?? ''
  const frames: SseEventFrame[] = []
  for (const rawBlock of parts) {
    if (!rawBlock.trim()) continue
    let event = 'message'
    const dataLines: string[] = []
    for (const line of rawBlock.split('\n')) {
      if (line.startsWith('event:')) event = line.slice(6).trim()
      else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim())
    }
    if (!dataLines.length) continue
    const rawData = dataLines.join('\n')
    try {
      frames.push({ event, data: JSON.parse(rawData) })
    } catch {
      frames.push({ event, data: rawData })
    }
  }
  return { frames, rest }
}

/** 消费带鉴权的 POST SSE 流（逐帧回调，绝不等待全量结束才展示进度）。 */
export async function streamSse(
  path: string,
  body: unknown,
  onEvent: (frame: SseEventFrame) => void,
  options: { signal?: AbortSignal; timeout?: number } = {},
): Promise<void> {
  const controller = new AbortController()
  const abort = () => controller.abort()
  options.signal?.addEventListener('abort', abort, { once: true })
  if (options.signal?.aborted) controller.abort()
  const timer = globalThis.setTimeout(abort, options.timeout ?? 180_000)
  const token = typeof sessionStorage !== 'undefined' ? sessionStorage.getItem(TOKEN_KEY) : null
  try {
    const response = await fetch(`/api/v1${path}`, {
      method: 'POST',
      signal: controller.signal,
      headers: {
        Accept: 'text/event-stream',
        'Content-Type': 'application/json',
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
      },
      body: JSON.stringify(body),
    })
    if (!response.ok) {
      const payload = await response.json().catch(() => null)
      if (response.status === 401 && token && typeof window !== 'undefined') window.dispatchEvent(new Event('etl:unauthorized'))
      throw new ApiError(payload?.message || `流式请求失败（${response.status}）`, response.status, payload?.code || 'HTTP_ERROR', payload?.detail)
    }
    if (!response.body) {
      const text = await response.text()
      const { frames } = parseSseBuffer(text + '\n\n')
      for (const frame of frames) onEvent(frame)
      return
    }
    const reader = response.body.getReader()
    const decoder = new TextDecoder()
    let buffer = ''
    while (true) {
      const { value, done } = await reader.read()
      if (done) break
      buffer += decoder.decode(value, { stream: true })
      const parsed = parseSseBuffer(buffer)
      buffer = parsed.rest
      for (const frame of parsed.frames) onEvent(frame)
    }
    if (buffer.trim()) {
      const { frames } = parseSseBuffer(buffer + '\n\n')
      for (const frame of frames) onEvent(frame)
    }
  } catch (error) {
    if (error instanceof ApiError) throw error
    if (controller.signal.aborted) {
      if (options.signal?.aborted) throw new DOMException('请求已取消', 'AbortError')
      throw new ApiError('流式分析超时，请检查查询状态。', 0, 'TIMEOUT')
    }
    throw new ApiError('无法连接流式服务，请检查后端地址与服务状态。', 0, 'NETWORK_ERROR')
  } finally {
    globalThis.clearTimeout(timer)
    options.signal?.removeEventListener('abort', abort)
  }
}
