export interface RetryConfig {
  name: string
  limit: number
}
export interface StringMap {
  [key: string]: string
}
export type Handle<T> = (data: T, header?: StringMap) => Promise<number>
export type Process<T> = (data: T, header?: StringMap) => Promise<number>
export type Consume<T> = (handle: (data: T, header?: StringMap) => Promise<number>) => void
export type Read<T> = Consume<T>
export type Subscribe<T> = Consume<T>
export type Receive<T> = Consume<T>
export type Get<T> = Consume<T>
export type Fetch<T> = Consume<T>
export type Produce<T, R> = (data: T) => Promise<R>
export type Write<T, R> = Produce<T, R>
export type Publish<T, R> = Produce<T, R>
export type Send<T, R> = Produce<T, R>
export type Put<T, R> = Produce<T, R>
export type Set<T, R> = Produce<T, R>

export interface ErrorMessage {
  field: string
  code: string
  param?: string | number | Date
  message?: string
}
export interface NumberMap {
  [key: number]: number
}
export function createRetry(obj?: NumberMap): number[] {
  const r: number[] = []
  if (!obj) {
    return r
  }
  const max = 200
  for (let i = 1; i <= max; i++) {
    const v = obj[i]
    if (v && typeof v === "number") {
      r.push(v)
    } else {
      return r
    }
  }
  return r
}
export function toString(v: any, attributes?: StringMap): string {
  if (attributes) {
    const ks = Object.keys(attributes)
    if (ks.length > 0) {
      if (typeof v === "string") {
        return v + " " + JSON.stringify(attributes)
      } else {
        return JSON.stringify(v) + " " + JSON.stringify(attributes)
      }
    } else {
      return ts(v)
    }
  } else {
    return ts(v)
  }
}
function ts(v: any): string {
  if (typeof v === "string") {
    return v
  } else {
    return JSON.stringify(v)
  }
}
export class RetryService<T, R> {
  constructor(
    private send: (data: T, attributes?: StringMap) => Promise<R>,
    public logError?: (msg: string) => void,
    public logInfo?: (msg: string) => void,
  ) {
    this.retry = this.retry.bind(this)
  }
  retry(data: T, header?: StringMap): Promise<R> {
    return this.send(data, header)
      .then((res) => {
        if (this.logInfo) {
          this.logInfo(`Retry put to mq success.`)
        }
        return res
      })
      .catch((err) => {
        if (this.logError) {
          this.logError(`Retry put to mq error: ` + toString(err))
        }
        throw err
      })
  }
}
// tslint:disable-next-line:max-classes-per-file
export class ErrorHandler<T> {
  constructor(public logError?: (msg: string) => void) {
    this.error = this.error.bind(this)
  }
  error(data: T, header?: StringMap): Promise<void> {
    if (data && this.logError) {
      this.logError(`Fail to consume message: ` + toString(data, header))
    }
    return new Promise((resolve) => resolve())
  }
}
export async function writeOnce<T>(
  writeTo: (data: T) => Promise<number>,
  data: T,
  attributes?: StringMap | undefined,
  handleError?: (data: T, header?: StringMap) => Promise<void>,
  logError?: (msg: string) => void,
): Promise<number> {
  try {
    const r = await writeTo(data)
    return r
  } catch (er1) {
    if (logError) {
      logError(`Fail to write ${toString(data)} . Error: ${toString(er1)}`)
    }
    if (handleError) {
      await handleError(data, attributes)
    }
    throw er1
  }
}

export async function write<T, R>(
  writeTo: (data: T) => Promise<number>,
  data: T,
  attributes?: StringMap | undefined,
  handleError?: (data: T, header?: StringMap) => Promise<void>,
  retry?: (data: T, header?: StringMap) => Promise<R>,
  limitRetry?: number,
  retryCountName?: string,
  logError?: (msg: string) => void,
  logInfo?: (msg: string) => void,
): Promise<number> {
  try {
    const r = await writeTo(data)
    return r
  } catch (er1) {
    if (logError) {
      logError(`Fail to write ${toString(data)} . Error: ${toString(er1)}`)
    }
    if (!retry) {
      if (handleError) {
        await handleError(data, attributes)
      }
      throw er1
    }
    let retryCount = 0
    if (!retryCountName) {
      retryCountName = "retryCount"
    }
    if (!limitRetry) {
      limitRetry = 0
    }
    if (!attributes) {
      attributes = {}
    }
    const s = attributes[retryCountName]
    if (s && !isNaN(s as any)) {
      retryCount = Number(s)
    }
    retryCount++
    if (retryCount > limitRetry) {
      if (logInfo) {
        logInfo(`No more retry. Retry limitation: ${limitRetry} . Message: ${toString(data, attributes)}.`)
      }
      if (handleError) {
        await handleError(data, attributes)
        throw er1
      } else {
        throw er1
      }
    } else {
      if (logInfo) {
        logInfo(`Retry: ${retryCount} . Message: ${toString(data, attributes)}.`)
      }
      attributes[retryCountName] = retryCount.toString()
      try {
        await retry(data, attributes)
        return 0
      } catch (er2) {
        if (logError) {
          logError(`Cannot retry ${toString(data, attributes)} . Error: ${toString(er1)}.`)
        }
        throw er2
      }
    }
  }
}

export async function writeWithRetry<T>(
  t: T,
  writeT: (x: T) => Promise<number>,
  retries: number[],
  handleError?: (data: T, header?: StringMap) => Promise<void>,
  logError?: (msg: string) => void,
): Promise<number> {
  const l = retries.length
  const l1 = l - 1
  let i = 0
  let flag = true
  let error: any
  while (flag) {
    try {
      const res = await writeT(t)
      if (logError && i > 0) {
        logError(`Write successfully after ${i} retries: ${toString(t)}`)
      }
      error = null
      return res
    } catch (err) {
      error = err
      if (i >= l1) {
        flag = false
        if (logError) {
          logError(`Failed to write after ${i} retries: ${toString(t)}. Error: ${toString(err)}`)
        }
        if (handleError) {
          handleError(t)
        }
        break
      } else {
        if (logError) {
          logError(`Retrying ${i + 1} of ${l} after error: ${err}`)
        }
        await new Promise((res) => setTimeout(res, retries[i]))
      }
    }
    i++
  }
  if (error) {
    throw new Error(`after ${l} attempts, last error: ${error}`)
  }
  return 0
}

export class RetryWriter<T> {
  writeTo: (data: T) => Promise<number>
  constructor(
    writeT: (data: T) => Promise<number>,
    public retries: number[],
    public writeError?: (data: T) => Promise<number>,
    public logError?: (msg: string) => void,
  ) {
    this.writeTo = writeT
    this.write = this.write.bind(this)
  }
  write(data: T): Promise<number> {
    return writeTo(data, this.writeTo, this.retries, this.writeError, this.logError)
  }
}
export async function writeTo<T>(
  t: T,
  writeT: (x: T) => Promise<number>,
  retries?: number[],
  writeError?: (x: T) => Promise<number>,
  logError?: (msg: string) => void,
): Promise<number> {
  if (!retries || retries.length === 0) {
    return writeT(t)
      .then((r) => r)
      .catch((err) => {
        if (logError && err) {
          logError("Error: " + toString(err))
        }
        if (writeError) {
          return writeError(t)
        } else {
          throw err
        }
      })
  } else {
    const l = retries.length
    const l1 = l - 1
    let i = 0
    let flag = true
    let error: any
    while (flag) {
      try {
        const res = await writeT(t)
        if (logError && i > 0) {
          logError(`Write successfully after ${i} retries: ${toString(t)}`)
        }
        error = null
        return res
      } catch (err) {
        error = err
        if (i >= l1) {
          flag = false
          if (logError) {
            logError(`Failed to write after ${i} retries: ${toString(t)}. Error: ${toString(err)}`)
          }
          if (writeError) {
            return writeError(t)
          }
          break
        } else {
          if (logError) {
            logError(`Retrying ${i + 1} of ${l} after error: ${err}`)
          }
          await new Promise((res) => setTimeout(res, retries[i]))
        }
      }
      i++
    }
    if (error) {
      throw new Error(`after ${l} attempts, last error: ${error}`)
    }
    return 0
  }
}

// tslint:disable-next-line:max-classes-per-file
export class RetrySender<T, R> {
  sendTo: (data: T, attributes?: StringMap) => Promise<R>
  constructor(
    sendT: (data: T, attributes?: StringMap) => Promise<R>,
    public retries: number[],
    public writeError?: (data: T, attributes?: StringMap) => Promise<R>,
    public logError?: (msg: string) => void,
  ) {
    this.sendTo = sendT
    this.send = this.send.bind(this)
  }
  send(data: T, attributes?: StringMap): Promise<R> {
    return send(data, this.sendTo, this.retries, this.writeError, this.logError)
  }
}
export async function send<T, R>(
  t: T,
  writeT: (data: T, attributes?: StringMap) => Promise<R>,
  retries?: number[],
  writeError?: (data: T, attributes?: StringMap) => Promise<R>,
  logError?: (msg: string) => void,
): Promise<R> {
  if (!retries || retries.length === 0) {
    return writeT(t)
      .then((r) => r)
      .catch((err) => {
        if (logError && err) {
          logError("Error: " + toString(err))
        }
        if (writeError) {
          return writeError(t)
        } else {
          throw err
        }
      })
  } else {
    const l = retries.length
    const l1 = l - 1
    let i = 0
    let flag = true
    let error: any
    while (flag) {
      try {
        const res = await writeT(t)
        if (logError && i > 0) {
          logError(`Write successfully after ${i} retries: ${toString(t)}`)
        }
        error = null
        return res
      } catch (err) {
        error = err
        if (i >= l1) {
          flag = false
          if (logError) {
            logError(`Failed to write after ${i} retries: ${toString(t)}. Error: ${toString(err)}`)
          }
          if (writeError) {
            return writeError(t)
          }
          break
        } else {
          if (logError) {
            logError(`Retrying ${i + 1} of ${l} after error: ${err}`)
          }
          await new Promise((res) => setTimeout(res, retries[i]))
        }
      }
      i++
    }
    if (error) {
      throw new Error(`after ${l} attempts, last error: ${error}`)
    }
    return "" as any
  }
}

export class Processor<T, R> {
  constructor(
    protected write: (data: T) => Promise<number>,
    protected validate?: (obj: T) => Promise<ErrorMessage[]>,
    protected retries?: number[],
    protected handleError?: (obj: T, header?: StringMap) => Promise<void>,
    protected logError?: (msg: string) => void,
    protected logInfo?: (msg: string) => void,
    json?: boolean,
  ) {
    if (json === false) {
      this.json = false
    } else {
      this.json = true
    }
    this.process = this.process.bind(this)
  }
  json?: boolean
  async process(data: T, attributes?: StringMap): Promise<number> {
    if (this.logInfo) {
      this.logInfo(`Received message: ${toString(data)}`)
    }
    if (typeof data === "string" && this.json) {
      try {
        data = JSON.parse(data)
      } catch (er0) {
        if (this.logError) {
          this.logError("Invalid data: " + er0)
        }
        return -2
      }
    }
    if (this.validate) {
      const errors = await this.validate(data)
      if (errors && errors.length > 0) {
        if (this.logError) {
          this.logError(`Message is invalid: ${toString(data, attributes)} . Error: ${toString(errors)}`)
        }
        return 0
      }
    }
    if (this.retries && this.retries.length > 0) {
      try {
        const res = await writeWithRetry<T>(data, this.write, this.retries, this.handleError, this.logError)
        return res
      } catch (err) {
        if (this.logError) {
          this.logError(`Retry failed. Details: ${toString(err)}`)
        }
        return -1
      }
    } else {
      return writeOnce<T>(this.write, data, attributes, this.handleError, this.logError)
    }
  }
}
export class RetryProcessor<T, R> {
  constructor(
    protected write: (data: T) => Promise<number>,
    protected retry: (data: T, header?: StringMap) => Promise<R>,
    protected validate?: (obj: T) => Promise<ErrorMessage[]>,
    protected handleError?: (obj: T, header?: StringMap) => Promise<void>,
    protected logError?: (msg: string) => void,
    protected logInfo?: (msg: string) => void,
    limitRetry?: number,
    retryCountName?: string,
    json?: boolean,
  ) {
    if (json === false) {
      this.json = false
    } else {
      this.json = true
    }
    if (!retryCountName || retryCountName.length === 0) {
      this.retryCountName = "retryCount"
    } else {
      this.retryCountName = retryCountName
    }
    if (limitRetry) {
      this.limitRetry = limitRetry
    } else {
      this.limitRetry = 0
    }
    this.process = this.process.bind(this)
  }
  json?: boolean
  retryCountName: string
  limitRetry: number
  async process(data: T, attributes?: StringMap): Promise<number> {
    if (this.logInfo) {
      this.logInfo(`Received message: ${toString(data)}`)
    }
    if (typeof data === "string" && this.json) {
      try {
        data = JSON.parse(data)
      } catch (er0) {
        if (this.logError) {
          this.logError("Invalid data: " + er0)
        }
        return -2
      }
    }
    if (this.validate) {
      const errors = await this.validate(data)
      if (errors && errors.length > 0) {
        if (this.logError) {
          this.logError(`Message is invalid: ${toString(data, attributes)} . Error: ${toString(errors)}`)
        }
        return 0
      }
    }
    return write<T, R>(this.write, data, attributes, this.handleError, this.retry, this.limitRetry, this.retryCountName, this.logError, this.logInfo)
  }
}
