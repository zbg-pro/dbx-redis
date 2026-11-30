/* DBX 插件 RPC 封装：sidecar 方法走 window.dbxPlugin.invoke，连接缓存走 host.storage。
 *
 * 宿主缺失（直接在普通浏览器里打开 ui/index.html）时不抛异常，只标记 available=false，
 * 由 app.js 显示中文提示，避免白屏。
 */
(() => {
  'use strict';

  const CACHE_FALLBACK_PREFIX = 'dbxRedis.';

  // 每次调用时再取宿主对象：避免宿主注入晚于本脚本加载时永久判定为不可用。
  function host() {
    return window.dbxPlugin;
  }

  const available = Boolean(host() && typeof host().invoke === 'function');

  function requirePlugin() {
    const plugin = host();
    if (!plugin || typeof plugin.invoke !== 'function') {
      throw new Error('当前环境不支持 DBX 插件 RPC：window.dbxPlugin 不存在，请在 DBX 宿主中打开本插件');
    }
    return plugin;
  }

  // 宿主/ sidecar 的错误对象形态不统一（Error、{code,message}、字符串），统一成 Error。
  function toError(err, method) {
    if (err instanceof Error) return err;
    if (typeof err === 'string' && err) return new Error(err);
    if (err && typeof err === 'object') {
      const message = err.message || (err.data && err.data.message);
      if (message) {
        const wrapped = new Error(message);
        if (err.code !== undefined) wrapped.code = err.code;
        return wrapped;
      }
    }
    return new Error(`${method} 调用失败`);
  }

  // rpc 调用 sidecar 方法；opts.timeoutMs 省略时用宿主默认（30s，上限 300s）。
  async function rpc(method, params = {}, opts = {}) {
    const host = requirePlugin();
    try {
      const options = {};
      if (opts && opts.timeoutMs) options.timeoutMs = opts.timeoutMs;
      return await host.invoke(method, params, options);
    } catch (err) {
      throw toError(err, method);
    }
  }

  // host.storage 是连接配置的缓存副本（非权威）。缓存不可用时退回 localStorage，
  // 只影响“从缓存恢复”，不影响正式连接配置。
  function fallbackGet(key) {
    try {
      return window.localStorage.getItem(CACHE_FALLBACK_PREFIX + key);
    } catch {
      return null;
    }
  }

  function fallbackSet(key, value) {
    try {
      window.localStorage.setItem(CACHE_FALLBACK_PREFIX + key, value);
    } catch {
      /* 存储不可用时忽略 */
    }
  }

  async function storageGet(key) {
    const plugin = host();
    if (plugin && typeof plugin.request === 'function') {
      try {
        const result = await plugin.request('host.storageGet', { key });
        if (result && typeof result === 'object' && 'value' in result) return result.value;
        return result;
      } catch (err) {
        console.warn('[dbx-redis] host.storageGet 失败，改用本地缓存：', err);
      }
    }
    return fallbackGet(key);
  }

  async function storageSet(key, value) {
    const plugin = host();
    if (plugin && typeof plugin.request === 'function') {
      try {
        await plugin.request('host.storageSet', { key, value });
        return;
      } catch (err) {
        console.warn('[dbx-redis] host.storageSet 失败，改用本地缓存：', err);
      }
    }
    fallbackSet(key, value);
  }

  window.DbxRpc = { available, rpc, storageGet, storageSet };
})();
