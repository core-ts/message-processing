import { ErrorMessage, StringMap, toString } from "./core"
import { writeWithRetry as retry2 } from "./retry"
import { write as writeTo } from "./write"

export function createHandler<T, R>(
  write: (data: T) => Promise<number>,
  validate: (obj: T) => Promise<ErrorMessage[]>,
  retry: (data: T, header?: StringMap) => Promise<R>,
  limitRetry: number,
  retryCountName?: string,
  handleError?: (obj: T, header?: StringMap) => Promise<void>,
  logError?: (msg: string) => void,
  logInfo?: (msg: string) => void,
  json?: boolean,
): Handler<T, R> {
  return new Handler<T, R>(write, validate, [], handleError, logError, logInfo, retry, limitRetry, retryCountName, json)
}
export class Handler<T, R> {
  constructor(
    protected write: (data: T) => Promise<number>,
    protected validate?: (obj: T) => Promise<ErrorMessage[]>,
    protected retries?: number[],
    protected handleError?: (obj: T, header?: StringMap) => Promise<void>,
    protected logError?: (msg: string) => void,
    protected logInfo?: (msg: string) => void,
    protected retry?: (data: T, header?: StringMap) => Promise<R>,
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
    this.handle = this.handle.bind(this)
  }
  json?: boolean
  retryCountName: string
  limitRetry: number
  async handle(data: T, attributes?: StringMap): Promise<number> {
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
        const res = await retry2<T>(data, this.write, this.retries, this.handleError, this.logError)
        return res
      } catch (err) {
        if (this.logError) {
          this.logError(`Retry failed. Details: ${toString(err)}`)
        }
        return -1
      }
    } else {
      return writeTo<T, R>(this.write, data, attributes, this.handleError, this.retry, this.limitRetry, this.retryCountName, this.logError, this.logInfo)
    }
  }
}
