var __awaiter = (this && this.__awaiter) || function (thisArg, _arguments, P, generator) {
  function adopt(value) { return value instanceof P ? value : new P(function (resolve) { resolve(value); }); }
  return new (P || (P = Promise))(function (resolve, reject) {
    function fulfilled(value) { try { step(generator.next(value)); } catch (e) { reject(e); } }
    function rejected(value) { try { step(generator["throw"](value)); } catch (e) { reject(e); } }
    function step(result) { result.done ? resolve(result.value) : adopt(result.value).then(fulfilled, rejected); }
    step((generator = generator.apply(thisArg, _arguments || [])).next());
  });
};
export function createRetry(obj) {
  const r = [];
  if (!obj) {
    return r;
  }
  const max = 200;
  for (let i = 1; i <= max; i++) {
    const v = obj[i];
    if (v && typeof v === "number") {
      r.push(v);
    }
    else {
      return r;
    }
  }
  return r;
}
export function toString(v, attributes) {
  if (attributes) {
    const ks = Object.keys(attributes);
    if (ks.length > 0) {
      if (typeof v === "string") {
        return v + " " + JSON.stringify(attributes);
      }
      else {
        return JSON.stringify(v) + " " + JSON.stringify(attributes);
      }
    }
    else {
      return ts(v);
    }
  }
  else {
    return ts(v);
  }
}
function ts(v) {
  if (typeof v === "string") {
    return v;
  }
  else {
    return JSON.stringify(v);
  }
}
export class RetryService {
  constructor(send, logError, logInfo) {
    this.send = send;
    this.logError = logError;
    this.logInfo = logInfo;
    this.retry = this.retry.bind(this);
  }
  retry(data, header) {
    return this.send(data, header)
      .then((res) => {
      if (this.logInfo) {
        this.logInfo(`Retry put to mq success.`);
      }
      return res;
    })
      .catch((err) => {
      if (this.logError) {
        this.logError(`Retry put to mq error: ` + toString(err));
      }
      throw err;
    });
  }
}
export class ErrorHandler {
  constructor(logError) {
    this.logError = logError;
    this.error = this.error.bind(this);
  }
  error(data, header) {
    if (data && this.logError) {
      this.logError(`Fail to consume message: ` + toString(data, header));
    }
    return new Promise((resolve) => resolve());
  }
}
export function writeOnce(writeTo, data, attributes, handleError, logError) {
  return __awaiter(this, void 0, void 0, function* () {
    try {
      const r = yield writeTo(data);
      return r;
    }
    catch (er1) {
      if (logError) {
        logError(`Fail to write ${toString(data)} . Error: ${toString(er1)}`);
      }
      if (handleError) {
        yield handleError(data, attributes);
      }
      throw er1;
    }
  });
}
export function write(writeTo, data, attributes, handleError, retry, limitRetry, retryCountName, logError, logInfo) {
  return __awaiter(this, void 0, void 0, function* () {
    try {
      const r = yield writeTo(data);
      return r;
    }
    catch (er1) {
      if (logError) {
        logError(`Fail to write ${toString(data)} . Error: ${toString(er1)}`);
      }
      if (!retry) {
        if (handleError) {
          yield handleError(data, attributes);
        }
        throw er1;
      }
      let retryCount = 0;
      if (!retryCountName) {
        retryCountName = "retryCount";
      }
      if (!limitRetry) {
        limitRetry = 0;
      }
      if (!attributes) {
        attributes = {};
      }
      const s = attributes[retryCountName];
      if (s && !isNaN(s)) {
        retryCount = Number(s);
      }
      retryCount++;
      if (retryCount > limitRetry) {
        if (logInfo) {
          logInfo(`No more retry. Retry limitation: ${limitRetry} . Message: ${toString(data, attributes)}.`);
        }
        if (handleError) {
          yield handleError(data, attributes);
          throw er1;
        }
        else {
          throw er1;
        }
      }
      else {
        if (logInfo) {
          logInfo(`Retry: ${retryCount} . Message: ${toString(data, attributes)}.`);
        }
        attributes[retryCountName] = retryCount.toString();
        try {
          yield retry(data, attributes);
          return 0;
        }
        catch (er2) {
          if (logError) {
            logError(`Cannot retry ${toString(data, attributes)} . Error: ${toString(er1)}.`);
          }
          throw er2;
        }
      }
    }
  });
}
export function writeWithRetry(t, writeT, retries, handleError, logError) {
  return __awaiter(this, void 0, void 0, function* () {
    const l = retries.length;
    const l1 = l - 1;
    let i = 0;
    let flag = true;
    let error;
    while (flag) {
      try {
        const res = yield writeT(t);
        if (logError && i > 0) {
          logError(`Write successfully after ${i} retries: ${toString(t)}`);
        }
        error = null;
        return res;
      }
      catch (err) {
        error = err;
        if (i >= l1) {
          flag = false;
          if (logError) {
            logError(`Failed to write after ${i} retries: ${toString(t)}. Error: ${toString(err)}`);
          }
          if (handleError) {
            handleError(t);
          }
          break;
        }
        else {
          if (logError) {
            logError(`Retrying ${i + 1} of ${l} after error: ${err}`);
          }
          yield new Promise((res) => setTimeout(res, retries[i]));
        }
      }
      i++;
    }
    if (error) {
      throw new Error(`after ${l} attempts, last error: ${error}`);
    }
    return 0;
  });
}
export class RetryWriter {
  constructor(writeT, retries, writeError, logError) {
    this.retries = retries;
    this.writeError = writeError;
    this.logError = logError;
    this.writeTo = writeT;
    this.write = this.write.bind(this);
  }
  write(data) {
    return writeTo(data, this.writeTo, this.retries, this.writeError, this.logError);
  }
}
export function writeTo(t, writeT, retries, writeError, logError) {
  return __awaiter(this, void 0, void 0, function* () {
    if (!retries || retries.length === 0) {
      return writeT(t)
        .then((r) => r)
        .catch((err) => {
        if (logError && err) {
          logError("Error: " + toString(err));
        }
        if (writeError) {
          return writeError(t);
        }
        else {
          throw err;
        }
      });
    }
    else {
      const l = retries.length;
      const l1 = l - 1;
      let i = 0;
      let flag = true;
      let error;
      while (flag) {
        try {
          const res = yield writeT(t);
          if (logError && i > 0) {
            logError(`Write successfully after ${i} retries: ${toString(t)}`);
          }
          error = null;
          return res;
        }
        catch (err) {
          error = err;
          if (i >= l1) {
            flag = false;
            if (logError) {
              logError(`Failed to write after ${i} retries: ${toString(t)}. Error: ${toString(err)}`);
            }
            if (writeError) {
              return writeError(t);
            }
            break;
          }
          else {
            if (logError) {
              logError(`Retrying ${i + 1} of ${l} after error: ${err}`);
            }
            yield new Promise((res) => setTimeout(res, retries[i]));
          }
        }
        i++;
      }
      if (error) {
        throw new Error(`after ${l} attempts, last error: ${error}`);
      }
      return 0;
    }
  });
}
export class RetrySender {
  constructor(sendT, retries, writeError, logError) {
    this.retries = retries;
    this.writeError = writeError;
    this.logError = logError;
    this.sendTo = sendT;
    this.send = this.send.bind(this);
  }
  send(data, attributes) {
    return send(data, this.sendTo, this.retries, this.writeError, this.logError);
  }
}
export function send(t, writeT, retries, writeError, logError) {
  return __awaiter(this, void 0, void 0, function* () {
    if (!retries || retries.length === 0) {
      return writeT(t)
        .then((r) => r)
        .catch((err) => {
        if (logError && err) {
          logError("Error: " + toString(err));
        }
        if (writeError) {
          return writeError(t);
        }
        else {
          throw err;
        }
      });
    }
    else {
      const l = retries.length;
      const l1 = l - 1;
      let i = 0;
      let flag = true;
      let error;
      while (flag) {
        try {
          const res = yield writeT(t);
          if (logError && i > 0) {
            logError(`Write successfully after ${i} retries: ${toString(t)}`);
          }
          error = null;
          return res;
        }
        catch (err) {
          error = err;
          if (i >= l1) {
            flag = false;
            if (logError) {
              logError(`Failed to write after ${i} retries: ${toString(t)}. Error: ${toString(err)}`);
            }
            if (writeError) {
              return writeError(t);
            }
            break;
          }
          else {
            if (logError) {
              logError(`Retrying ${i + 1} of ${l} after error: ${err}`);
            }
            yield new Promise((res) => setTimeout(res, retries[i]));
          }
        }
        i++;
      }
      if (error) {
        throw new Error(`after ${l} attempts, last error: ${error}`);
      }
      return "";
    }
  });
}
export class Processor {
  constructor(write, validate, retries, handleError, logError, logInfo, json) {
    this.write = write;
    this.validate = validate;
    this.retries = retries;
    this.handleError = handleError;
    this.logError = logError;
    this.logInfo = logInfo;
    if (json === false) {
      this.json = false;
    }
    else {
      this.json = true;
    }
    this.process = this.process.bind(this);
  }
  process(data, attributes) {
    return __awaiter(this, void 0, void 0, function* () {
      if (this.logInfo) {
        this.logInfo(`Received message: ${toString(data)}`);
      }
      if (typeof data === "string" && this.json) {
        try {
          data = JSON.parse(data);
        }
        catch (er0) {
          if (this.logError) {
            this.logError("Invalid data: " + er0);
          }
          return -2;
        }
      }
      if (this.validate) {
        const errors = yield this.validate(data);
        if (errors && errors.length > 0) {
          if (this.logError) {
            this.logError(`Message is invalid: ${toString(data, attributes)} . Error: ${toString(errors)}`);
          }
          return 0;
        }
      }
      if (this.retries && this.retries.length > 0) {
        try {
          const res = yield writeWithRetry(data, this.write, this.retries, this.handleError, this.logError);
          return res;
        }
        catch (err) {
          if (this.logError) {
            this.logError(`Retry failed. Details: ${toString(err)}`);
          }
          return -1;
        }
      }
      else {
        return writeOnce(this.write, data, attributes, this.handleError, this.logError);
      }
    });
  }
}
export class RetryProcessor {
  constructor(write, retry, validate, handleError, logError, logInfo, limitRetry, retryCountName, json) {
    this.write = write;
    this.retry = retry;
    this.validate = validate;
    this.handleError = handleError;
    this.logError = logError;
    this.logInfo = logInfo;
    if (json === false) {
      this.json = false;
    }
    else {
      this.json = true;
    }
    if (!retryCountName || retryCountName.length === 0) {
      this.retryCountName = "retryCount";
    }
    else {
      this.retryCountName = retryCountName;
    }
    if (limitRetry) {
      this.limitRetry = limitRetry;
    }
    else {
      this.limitRetry = 0;
    }
    this.process = this.process.bind(this);
  }
  process(data, attributes) {
    return __awaiter(this, void 0, void 0, function* () {
      if (this.logInfo) {
        this.logInfo(`Received message: ${toString(data)}`);
      }
      if (typeof data === "string" && this.json) {
        try {
          data = JSON.parse(data);
        }
        catch (er0) {
          if (this.logError) {
            this.logError("Invalid data: " + er0);
          }
          return -2;
        }
      }
      if (this.validate) {
        const errors = yield this.validate(data);
        if (errors && errors.length > 0) {
          if (this.logError) {
            this.logError(`Message is invalid: ${toString(data, attributes)} . Error: ${toString(errors)}`);
          }
          return 0;
        }
      }
      return write(this.write, data, attributes, this.handleError, this.retry, this.limitRetry, this.retryCountName, this.logError, this.logInfo);
    });
  }
}
