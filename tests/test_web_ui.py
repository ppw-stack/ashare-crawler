from __future__ import annotations

import json
import re
import secrets
import shutil
import subprocess
from pathlib import Path

import pytest

INDEX_HTML = Path(__file__).resolve().parents[1] / "src" / "ashare_crawler" / "web" / "index.html"
INIT_MARKER = "// ==================== SEARCH DEBOUNCE & INIT ===================="
# Throwaway cookie value generated per test run and injected into the UI fixture.
TEST_COOKIE_VALUE = secrets.token_hex(5)

NODE_RUNNER = r"""
const fs = require('fs');
const vm = require('vm');

const scriptPath = process.argv[1];
const testCase = process.argv[2];
const html = fs.readFileSync(scriptPath, 'utf8');
const scripts = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)];
if (scripts.length < 2) {
  throw new Error('Expected main inline <script> block in index.html');
}
const rawScript = scripts[scripts.length - 1][1];
const markerIdx = rawScript.indexOf(process.argv[3]);
// Per-run throwaway cookie value injected by the test; no cookie literal lives in the repo.
const testCookieValue = process.argv[4];
if (markerIdx === -1) {
  throw new Error('Could not locate INIT marker in index.html script');
}
const appScript = rawScript.slice(0, markerIdx);

const elements = new Map();
function getEl(id) {
  if (!elements.has(id)) {
    const cls = new Set();
    elements.set(id, {
      id,
      innerHTML: '',
      textContent: '',
      className: '',
      value: '',
      style: {},
      classList: {
        add(...names) { names.forEach(n => cls.add(n)); },
        remove(...names) { names.forEach(n => cls.delete(n)); },
        toggle(name, force) {
          if (force === undefined) {
            if (cls.has(name)) { cls.delete(name); return false; }
            cls.add(name); return true;
          }
          if (force) cls.add(name); else cls.delete(name);
          return Boolean(force);
        },
        contains(name) { return cls.has(name); },
      },
      addEventListener() {},
      querySelectorAll() { return []; },
    });
  }
  return elements.get(id);
}

const sandbox = {
  console,
  Math,
  Number,
  String,
  Array,
  Object,
  JSON,
  Date,
  RegExp,
  Map,
  Set,
  Promise,
  setTimeout,
  clearTimeout,
  document: {
    getElementById: getEl,
    querySelectorAll: () => [],
    querySelector: () => null,
  },
  window: {
    addEventListener() {},
  },
  fetch: async () => { throw new Error('unexpected fetch'); },
};

const ctx = vm.createContext(sandbox);
vm.runInContext(appScript, ctx);

if (testCase === 'sidebar_fallback') {
  vm.runInContext(`
    state.currentSymbol = '600519.SH';
    state.realtimeMap = {
      '600519.SH': { price: 1510.25, pct_change: 1.85 },
      '000001.SZ': { price: null, pct_change: null },
      '300750.SZ': { price: 0, pct_change: 0 }
    };
    renderStockSidebar([
      { symbol: '600519.SH', name: '贵州茅台', latest_close: 1480.0, latest_pct_change: -0.5 },
      { symbol: '000001.SZ', name: '平安银行', latest_close: 11.42, latest_pct_change: -1.23 },
      { symbol: '601318.SH', name: '中国平安', latest_close: null, latest_pct_change: null },
      { symbol: '300750.SZ', name: '宁德时代', latest_close: 200.0, latest_pct_change: 2.0 }
    ]);
  `, ctx);
  console.log(JSON.stringify({ html: getEl('stock-list').innerHTML }));
} else if (testCase === 'quote_amount') {
  const results = {};
  vm.runInContext(`
    state.currentSymbol = '600519.SH';
    updateQuoteHeader({ price: 1500, pct_change: 1.0, prev_close: 1485, open: 1490, high: 1510, low: 1480, volume: 10000, amount: 0, source: 'eastmoney' }, []);
  `, ctx);
  results.zeroAmount = getEl('quote-amount').textContent;

  vm.runInContext(`
    updateQuoteHeader({ price: 1500, pct_change: 1.0, prev_close: 1485, open: 1490, high: 1510, low: 1480, volume: 10000, amount: null, source: 'eastmoney' }, []);
  `, ctx);
  results.nullAmount = getEl('quote-amount').textContent;

  vm.runInContext(`
    updateQuoteHeader(null, [{ close: 1500, pct_change: 0.5, change_amount: 7.5, open: 1495, high: 1505, low: 1490, volume: 20000, amount: 0, source: 'eastmoney', trade_date: '2026-12-16' }]);
  `, ctx);
  results.barZeroAmount = getEl('quote-amount').textContent;

  vm.runInContext(`
    updateQuoteHeader({ price: 1500, pct_change: 1.0, prev_close: 1485, open: 1490, high: 1510, low: 1480, volume: 10000, amount: 150000000, source: 'eastmoney' }, []);
  `, ctx);
  results.positiveAmountYi = getEl('quote-amount').textContent;

  vm.runInContext(`
    updateQuoteHeader({ price: 1500, pct_change: 1.0, prev_close: 1485, open: 1490, high: 1510, low: 1480, volume: 10000, amount: 250000, source: 'eastmoney' }, []);
  `, ctx);
  results.positiveAmountWan = getEl('quote-amount').textContent;

  console.log(JSON.stringify(results));
} else if (testCase === 'boards_updown') {
  vm.runInContext(`
    state.currentSymbol = '';
    tableCache.boards = [
      { board_code: 'BK0001', board_name: '有涨跌家数', board_type: 'industry', pct_change: 3.2, up_count: 18, down_count: 4, stock_count: 25, leading_stock: '茅台', source: 'eastmoney' },
      { board_code: 'BK0002', board_name: '仅成分股数', board_type: 'concept', pct_change: 1.5, up_count: null, down_count: null, stock_count: 42, leading_stock: null, source: 'ths' },
      { board_code: 'BK0003', board_name: '均缺失', board_type: 'concept', pct_change: -0.8, up_count: null, down_count: null, stock_count: null, leading_stock: null, source: 'eastmoney' },
      { board_code: 'BK0004', board_name: '仅上涨家数', board_type: 'industry', pct_change: 0.5, up_count: 9, down_count: null, stock_count: 15, leading_stock: null, source: 'eastmoney' }
    ];
    renderBoardsTable();
  `, ctx);
  console.log(JSON.stringify({ html: getEl('boards-tbody').innerHTML }));
} else if (testCase === 'sidebar_pagination') {
  const stocks = [
    { symbol: '600000.SH', name: '浦发银行', latest_close: 9.1, latest_pct_change: 0.5 },
    { symbol: '600001.SH', name: '邯郸钢铁', latest_close: 5.2, latest_pct_change: -0.3 },
    { symbol: '600002.SH', name: '齐鲁石化', latest_close: 6.3, latest_pct_change: 1.2 },
    { symbol: '600003.SH', name: '东北高速', latest_close: 4.4, latest_pct_change: 0.0 },
    { symbol: '600004.SH', name: '白云机场', latest_close: 10.5, latest_pct_change: 2.1 }
  ];
  const industryBoards = [
    { board_code: 'BK0100', board_name: '白酒', board_type: 'industry', pct_change: 2.5, leading_stock: '贵州茅台' },
    { board_code: 'BK0101', board_name: '银行', board_type: 'industry', pct_change: 1.1, leading_stock: '招商银行' },
    { board_code: 'BK0102', board_name: '半导体', board_type: 'industry', pct_change: -0.6, leading_stock: '中芯国际' }
  ];
  const conceptBoards = [
    { board_code: 'BK0200', board_name: '人工智能', board_type: 'concept', pct_change: 3.2, leading_stock: '科大讯飞' },
    { board_code: 'BK0201', board_name: '低空经济', board_type: 'concept', pct_change: 1.8, leading_stock: '万丰奥威' },
    { board_code: 'BK0202', board_name: '算力', board_type: 'concept', pct_change: 0.9, leading_stock: '中科曙光' }
  ];

  sandbox.URLSearchParams = URLSearchParams;
  sandbox.fetch = async (url) => {
    const u = new URL('http://localhost' + url);
    const limit = Number(u.searchParams.get('limit') || '200');
    const offset = Number(u.searchParams.get('offset') || '0');
    if (u.pathname === '/api/stocks') {
      const slice = stocks.slice(offset, offset + limit);
      return {
        ok: true,
        status: 200,
        json: async () => ({
          items: slice,
          count: slice.length,
          total: stocks.length,
          offset,
          limit,
          has_more: offset + slice.length < stocks.length
        })
      };
    }
    if (u.pathname === '/api/boards') {
      const bt = u.searchParams.get('board_type');
      const src = bt === 'industry' ? industryBoards : conceptBoards;
      const slice = src.slice(offset, offset + limit);
      return {
        ok: true,
        status: 200,
        json: async () => ({
          boards: slice,
          count: slice.length,
          total: src.length,
          offset,
          limit,
          has_more: offset + slice.length < src.length
        })
      };
    }
    throw new Error('unexpected url: ' + url);
  };

  (async () => {
    await vm.runInContext(`
      (async () => {
        state.sidebarPageSize = 2;
        state.sidebarTab = 'stock';
        await loadSidebarItems('');
      })()
    `, ctx);
    const afterFirstStock = {
      countText: getEl('sidebar-stock-count').textContent,
      loaded: vm.runInContext('state.stocksCache.length', ctx),
      hasMore: vm.runInContext('state.sidebarState.hasMore', ctx),
      footer: getEl('sidebar-list-footer').innerHTML,
    };

    await vm.runInContext(`loadAllSidebarItems()`, ctx);
    const afterAllStock = {
      countText: getEl('sidebar-stock-count').textContent,
      loaded: vm.runInContext('state.stocksCache.length', ctx),
      hasMore: vm.runInContext('state.sidebarState.hasMore', ctx),
      footer: getEl('sidebar-list-footer').innerHTML,
      html: getEl('stock-list').innerHTML,
    };

    await vm.runInContext(`
      (async () => {
        state.sidebarTab = 'industry';
        await loadSidebarItems('');
        await loadAllSidebarItems();
      })()
    `, ctx);
    const afterAllIndustry = {
      countText: getEl('sidebar-stock-count').textContent,
      loaded: vm.runInContext('state.sidebarBoardsCache.length', ctx),
      footer: getEl('sidebar-list-footer').innerHTML,
      html: getEl('stock-list').innerHTML,
    };

    await vm.runInContext(`
      (async () => {
        state.sidebarTab = 'concept';
        await loadSidebarItems('');
        await loadAllSidebarItems();
      })()
    `, ctx);
    const afterAllConcept = {
      countText: getEl('sidebar-stock-count').textContent,
      loaded: vm.runInContext('state.sidebarBoardsCache.length', ctx),
      footer: getEl('sidebar-list-footer').innerHTML,
      html: getEl('stock-list').innerHTML,
    };

    console.log(JSON.stringify({ afterFirstStock, afterAllStock, afterAllIndustry, afterAllConcept }));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'sidebar_auto_select_race') {
  const industry = [
    { board_code: 'BK0100', board_name: '白酒', board_type: 'industry' },
    { board_code: 'BK0101', board_name: '银行', board_type: 'industry' },
    { board_code: 'BK0102', board_name: '半导体', board_type: 'industry' }
  ];
  const pending = [];
  sandbox.URLSearchParams = URLSearchParams;
  sandbox.fetch = (url) => new Promise((resolve) => {
    const u = new URL('http://localhost' + url);
    if (u.pathname !== '/api/boards') throw new Error('unexpected url: ' + url);
    pending.push(() => resolve({
      ok: true,
      status: 200,
      json: async () => ({ boards: industry, count: industry.length, total: industry.length, has_more: false }),
    }));
  });
  sandbox.settleNextBoardList = () => pending.pop()();

  (async () => {
    const outcome = await vm.runInContext(`
      (async () => {
        loadKlineAndQuote = async () => {};
        loadBoardMembers = async () => {};
        state.sidebarTab = 'industry';
        // One auto-select load in flight; the user picks a different board before it responds.
        const inflight = loadSidebarItems('', false, true);
        await selectBoard('BK0102', { symbol: 'BK0102', name: '半导体', isBoard: true, boardType: 'industry' });
        const seqAtUserPick = state.selectionSeq;
        settleNextBoardList();
        await inflight;
        return { seqAtUserPick, finalSeq: state.selectionSeq, active: state.activeBoardCode };
      })()
    `, ctx);
    console.log(JSON.stringify(outcome));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'sidebar_failure') {
  sandbox.URLSearchParams = URLSearchParams;
  const stock = { symbol: '600000.SH', name: '浦发银行', latest_close: 9.1, latest_pct_change: 0.5 };
  const board = { board_code: 'BK0100', board_name: '白酒', board_type: 'industry', pct_change: 2.5, leading_stock: '贵州茅台' };
  let shouldFail = false;
  sandbox.fetch = async (url) => {
    if (shouldFail) throw new Error('network down');
    const u = new URL('http://localhost' + url);
    if (u.pathname === '/api/stocks') {
      return {
        ok: true,
        status: 200,
        json: async () => ({ items: [stock], count: 1, total: 1, offset: 0, limit: 200, has_more: false })
      };
    }
    if (u.pathname === '/api/boards') {
      return {
        ok: true,
        status: 200,
        json: async () => ({ boards: [board], count: 1, total: 1, offset: 0, limit: 200, has_more: false })
      };
    }
    throw new Error('unexpected url: ' + url);
  };

  (async () => {
    await vm.runInContext(`
      (async () => {
        state.sidebarTab = 'stock';
        await loadSidebarItems('');
      })()
    `, ctx);
    shouldFail = true;
    await vm.runInContext(`loadSidebarItems('')`, ctx);
    const stockFailure = {
      countText: getEl('sidebar-stock-count').textContent,
      loaded: vm.runInContext('state.stocksCache.length', ctx),
      footer: getEl('sidebar-list-footer').innerHTML,
      html: getEl('stock-list').innerHTML,
    };

    shouldFail = false;
    await vm.runInContext(`
      (async () => {
        state.sidebarTab = 'industry';
        await loadSidebarItems('');
      })()
    `, ctx);
    shouldFail = true;
    await vm.runInContext(`loadSidebarItems('')`, ctx);
    const boardFailure = {
      countText: getEl('sidebar-stock-count').textContent,
      loaded: vm.runInContext('state.sidebarBoardsCache.length', ctx),
      footer: getEl('sidebar-list-footer').innerHTML,
      html: getEl('stock-list').innerHTML,
    };

    console.log(JSON.stringify({ stockFailure, boardFailure }));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'intraday_display') {
  sandbox.URLSearchParams = URLSearchParams;
  sandbox.LightweightCharts = { LineStyle: { Dashed: 2 } };
  const calls = [];
  const makeSeries = (name) => ({
    data: [],
    visible: true,
    priceLines: [],
    setData(d) {
      this.data = d;
      calls.push({ series: name, op: 'setData', len: d.length, firstTimeType: d.length ? typeof d[0].time : null });
    },
    applyOptions(opts) {
      if (opts && 'visible' in opts) this.visible = opts.visible;
      calls.push({ series: name, op: 'applyOptions', opts });
    },
    createPriceLine(opts) {
      const line = { ...opts };
      this.priceLines.push(line);
      return line;
    },
    removePriceLine(line) {
      this.priceLines = this.priceLines.filter(l => l !== line);
    }
  });
  const tsCalls = [];
  const mockCandle = makeSeries('candle');
  const mockVolume = makeSeries('volume');
  const mockIntraPrice = makeSeries('intradayPrice');
  const mockIntraAvg = makeSeries('intradayAvg');
  const mockMa5 = makeSeries('ma5');
  const mockChart = {
    timeScale() {
      return {
        applyOptions(o) { tsCalls.push({ op: 'applyOptions', o }); },
        fitContent() { tsCalls.push({ op: 'fitContent' }); },
        setVisibleRange() {}
      };
    }
  };

  const fetchedUrls = [];
  sandbox.fetch = async (url) => {
    fetchedUrls.push(url);
    const u = new URL('http://localhost' + url);
    if (u.pathname === '/api/health') {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          status: 'ok',
          storage: { stock_count: 10, kline_bar_count: 100, intraday_bar_count: 240, board_count: 5 }
        })
      };
    }
    if (u.pathname === '/api/intraday') {
      if (u.searchParams.get('trade_date') === '2026-12-18') {
        return {
          ok: true,
          status: 200,
          json: async () => ({ symbol: u.searchParams.get('symbol'), trade_date: '2026-12-18', count: 0, items: [] })
        };
      }
      return {
        ok: true,
        status: 200,
        json: async () => ({
          symbol: u.searchParams.get('symbol'),
          trade_date: '2026-12-21',
          count: 2,
          items: [
            { symbol: '600519.SH', trade_date: '2026-12-21', trade_time: '09:30', price: 1510.0, avg_price: 1510.0, prev_close: 1500.0, volume: 12000, amount: 18120000, pct_change: 0.67, source: 'ths' },
            { symbol: '600519.SH', trade_date: '2026-12-21', trade_time: '09:31', price: 1515.0, avg_price: 1512.5, prev_close: 1500.0, volume: 15000, amount: 22725000, pct_change: 1.0, source: 'ths' }
          ]
        })
      };
    }
    throw new Error('unexpected url: ' + url);
  };

  (async () => {
    sandbox.__mocks = {
      chart: mockChart,
      candle: mockCandle,
      volume: mockVolume,
      intraPrice: mockIntraPrice,
      intraAvg: mockIntraAvg,
      ma5: mockMa5,
    };
    vm.runInContext(`
      tvChart = __mocks.chart;
      candleSeries = __mocks.candle;
      volumeSeries = __mocks.volume;
      intradayPriceSeries = __mocks.intraPrice;
      intradayAvgSeries = __mocks.intraAvg;
      maSeriesMap[5] = __mocks.ma5;
    `, ctx);

    await vm.runInContext(`loadHealth()`, ctx);
    const statIntraday = getEl('stat-intraday').textContent;

    await vm.runInContext(`
      (async () => {
        state.currentSymbol = '600519.SH';
        state.currentStockMeta = { symbol: '600519.SH', name: '贵州茅台', market: 'SH', industry: '白酒' };
        state.klinePeriod = 'intraday';
        await loadKlineAndQuote();
      })()
    `, ctx);

    const loaded = {
      priceCount: mockIntraPrice.data.length,
      avgCount: mockIntraAvg.data.length,
      volCount: mockVolume.data.length,
      firstTs: mockIntraPrice.data[0]?.time,
      secondTs: mockIntraPrice.data[1]?.time,
      prevCloseLines: mockIntraPrice.priceLines.length,
      prevClosePrice: mockIntraPrice.priceLines[0]?.price,
      candleVisible: mockCandle.visible,
      intraVisible: mockIntraPrice.visible,
      quotePrice: getEl('quote-price').textContent,
      quoteHigh: getEl('quote-high').textContent,
      quoteLow: getEl('quote-low').textContent,
      quotePrev: getEl('quote-prev').textContent,
      legendHtml: getEl('chart-legend').innerHTML,
      tableHtml: getEl('intraday-tbody').innerHTML,
      dateBadge: getEl('intraday-date-badge').textContent,
      syncLabel: getEl('btn-sync-kline-label').textContent,
    };

    // Test date filter returning empty state
    await vm.runInContext(`setIntradayDate('2026-12-18')`, ctx);
    const emptyState = {
      title: getEl('chart-empty-title').textContent,
      desc: getEl('chart-empty-desc').textContent,
    };

    // Test manual intraday sync refreshes and clears date filter
    await vm.runInContext(`syncCurrentSymbolKline()`, ctx);
    const afterSync = {
      intradayDate: vm.runInContext('state.intradayDate', ctx),
      toast: getEl('kline-action-toast').textContent,
      fetchedUrls,
    };

    const boardChecks = vm.runInContext(`({
      em: isBoardSymbol('BK0477'),
      emPref: isBoardSymbol('90.BK0477'),
      ths: isBoardSymbol('ths_881155'),
      bk: isBoardSymbol('bk_881155'),
      stock: isBoardSymbol('600519.SH'),
    })`, ctx);

    console.log(JSON.stringify({ statIntraday, loaded, emptyState, afterSync, boardChecks, calls }));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'board_members_view') {
  sandbox.URLSearchParams = URLSearchParams;
  sandbox.fetch = async (url) => {
    const u = new URL('http://localhost' + url);
    if (u.pathname === '/api/boards/ths_300008/members') {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          board_code: 'ths_300008',
          count: 2,
          items: [
            { board_code: 'ths_300008', board_type: 'concept', symbol: '000009.SZ', stock_name: '中国宝安', price: 10.5, pct_change: 5.0, industry: '新能源', source: 'ths' },
            { board_code: 'ths_300008', board_type: 'concept', symbol: '000021.SZ', stock_name: '深科技', price: 19.6, pct_change: -2.0, industry: '半导体', source: 'ths' }
          ]
        })
      };
    }
    if (u.pathname === '/api/kline') {
      return { ok: true, status: 200, json: async () => ({ items: [] }) };
    }
    if (u.pathname === '/api/boards') {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          boards: [
            { board_code: 'ths_300008', board_name: '新能源汽车', board_type: 'concept', pct_change: 2.32, latest_close: 3920.86, leading_stock: null, source: 'ths' },
            { board_code: 'ths_300013', board_name: '大飞机', board_type: 'concept', pct_change: 1.5, latest_close: 2100.0, leading_stock: '中航西飞', source: 'ths' }
          ],
          total: 2,
          has_more: false
        })
      };
    }
    if (u.pathname === '/api/stocks') {
      return { ok: true, status: 200, json: async () => ({ items: [], total: 0, has_more: false }) };
    }
    throw new Error('unexpected url: ' + url);
  };

  (async () => {
    await vm.runInContext(`
      (async () => {
        setSidebarTab('concept');
        await loadSidebarItems('');
      })()
    `, ctx);
    const sidebarHtml = getEl('stock-list').innerHTML;
    const conceptVisibility = {
      boardsHidden: getEl('boards-card').classList.contains('hidden'),
      membersHidden: getEl('board-members-card').classList.contains('hidden'),
    };

    await vm.runInContext(`
      selectBoard('ths_300008', { symbol: 'ths_300008', name: '新能源汽车', market: 'CONCEPT', isBoard: true, boardType: 'concept' })
    `, ctx);
    const afterSelectBoard = {
      title: getEl('board-members-title').textContent,
      count: getEl('board-members-count').textContent,
      tbody: getEl('board-members-tbody').innerHTML,
      backBoardHidden: getEl('btn-back-to-board').classList.contains('hidden'),
    };

    // Filter members by search keyword
    getEl('board-members-search').value = '宝安';
    vm.runInContext(`renderBoardMembersTable()`, ctx);
    const afterSearch = {
      count: getEl('board-members-count').textContent,
      tbody: getEl('board-members-tbody').innerHTML,
    };

    // Click a constituent stock while on concept tab -> stays on members card & reveals return button
    getEl('board-members-search').value = '';
    await vm.runInContext(`selectSymbol('000009.SZ', { symbol: '000009.SZ', name: '中国宝安' })`, ctx);
    const afterSelectMember = {
      boardsHidden: getEl('boards-card').classList.contains('hidden'),
      membersHidden: getEl('board-members-card').classList.contains('hidden'),
      backBoardHidden: getEl('btn-back-to-board').classList.contains('hidden'),
    };

    // Switch back to stock tab -> shows boards card again
    vm.runInContext(`setSidebarTab('stock')`, ctx);
    const afterBackToStock = {
      boardsHidden: getEl('boards-card').classList.contains('hidden'),
      membersHidden: getEl('board-members-card').classList.contains('hidden'),
    };

    // On the stock tab, opening a board shows its members with a way back to the boards list
    vm.runInContext(`selectSymbol('ths_300013', { symbol: 'ths_300013', name: '大飞机', market: 'CONCEPT', isBoard: true, boardType: 'concept' })`, ctx);
    const afterSelectBoardOnStockTab = {
      boardsHidden: getEl('boards-card').classList.contains('hidden'),
      membersHidden: getEl('board-members-card').classList.contains('hidden'),
      backListHidden: getEl('btn-back-to-boards-list').classList.contains('hidden'),
    };
    vm.runInContext(`returnToBoardsList()`, ctx);
    const afterReturnToBoardsList = {
      boardsHidden: getEl('boards-card').classList.contains('hidden'),
      membersHidden: getEl('board-members-card').classList.contains('hidden'),
      backListHidden: getEl('btn-back-to-boards-list').classList.contains('hidden'),
    };

    // Selecting a board again leaves the boards-list state and reopens the members list
    await vm.runInContext(`selectBoard('ths_300013', { symbol: 'ths_300013', name: '大飞机', market: 'CONCEPT', isBoard: true, boardType: 'concept' })`, ctx);
    const afterReselectBoard = {
      boardsHidden: getEl('boards-card').classList.contains('hidden'),
      membersHidden: getEl('board-members-card').classList.contains('hidden'),
      backListHidden: getEl('btn-back-to-boards-list').classList.contains('hidden'),
    };

    console.log(JSON.stringify({ sidebarHtml, conceptVisibility, afterSelectBoard, afterSearch, afterSelectMember, afterBackToStock, afterSelectBoardOnStockTab, afterReturnToBoardsList, afterReselectBoard }));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'cyq_panel_view') {
  (async () => {
    const fetchedUrls = [];
    sandbox.fetch = async (url) => {
      fetchedUrls.push(String(url));
      if (String(url).includes('end=2026-12-22')) {
        return {
          ok: true,
          json: async () => ({
            symbol: '600519.SH',
            adjust: 'qfq',
            count: 1,
            data_quality: {
              total_input_bars: 210,
              valid_turnover_bars: 210,
              missing_turnover_bars: 0,
              turnover_coverage: 1.0,
            },
            items: [{
              trade_date: '2026-12-22',
              close: 1500.0,
              benefit_part: 0.6123,
              avg_cost: 1480.5,
              cost_90_low: 1400.0,
              cost_90_high: 1560.0,
              concentration_90: 0.0541,
              cost_70_low: 1440.0,
              cost_70_high: 1520.0,
              concentration_70: 0.027,
            }],
            distribution_date: '2026-12-22',
            distribution: [
              { price: 1450.0, percent: 0.4 },
              { price: 1500.0, percent: 0.6 },
            ],
          }),
        };
      }
      return {
        ok: true,
        json: async () => ({
          symbol: '600519.SH',
          adjust: 'qfq',
          count: 2,
          data_quality: {
            total_input_bars: 210,
            valid_turnover_bars: 150,
            missing_turnover_bars: 60,
            turnover_coverage: 0.7143,
          },
          items: [
            {
              trade_date: '2026-12-22',
              close: 1500.0,
              benefit_part: 0.6123,
              avg_cost: 1480.5,
              cost_90_low: 1400.0,
              cost_90_high: 1560.0,
              concentration_90: 0.0541,
              cost_70_low: 1440.0,
              cost_70_high: 1520.0,
              concentration_70: 0.027,
            },
            {
              trade_date: '2026-12-23',
              close: 1520.0,
              benefit_part: 0.7525,
              avg_cost: 1485.0,
              cost_90_low: 1405.0,
              cost_90_high: 1565.0,
              concentration_90: 0.0539,
              cost_70_low: 1445.0,
              cost_70_high: 1525.0,
              concentration_70: 0.0269,
            },
          ],
          distribution_date: '2026-12-23',
          distribution: [
            { price: 1460.0, percent: 0.35 },
            { price: 1520.0, percent: 0.65 },
          ],
        }),
      };
    };

    const defaultCyqVisible = vm.runInContext(`state.cyqVisible`, ctx);
    vm.runInContext(`
      state.currentSymbol = '600519.SH';
      state.klinePeriod = '1d';
      state.klineAdjust = 'qfq';
      syncCyqControlsVisibility();
    `, ctx);

    await vm.runInContext(`loadCyqData()`, ctx);
    const afterOpen = {
      defaultCyqVisible,
      panelHidden: getEl('cyq-panel').classList.contains('hidden'),
      dateLabel: getEl('cyq-date-label').textContent,
      benefit: getEl('cyq-benefit').textContent,
      avgCost: getEl('cyq-avg-cost').textContent,
      qualityHidden: getEl('cyq-quality-badge').classList.contains('hidden'),
      qualityText: getEl('cyq-quality-badge').textContent,
      distCount: vm.runInContext(`state.cyqDistribution.length`, ctx),
    };

    // Hover to previous day and wait for debounce
    vm.runInContext(`scheduleCyqDistributionForDate('2026-12-22')`, ctx);
    await new Promise(resolve => setTimeout(resolve, 200));
    const afterHover = {
      dateLabel: getEl('cyq-date-label').textContent,
      benefit: getEl('cyq-benefit').textContent,
      qualityHidden: getEl('cyq-quality-badge').classList.contains('hidden'),
      distDate: vm.runInContext(`state.cyqDistributionDate`, ctx),
    };

    // Toggle closes then re-opens
    await vm.runInContext(`toggleCyqPanel()`, ctx);
    const afterClose = { panelHidden: getEl('cyq-panel').classList.contains('hidden') };
    await vm.runInContext(`toggleCyqPanel()`, ctx);
    const afterReopen = { panelHidden: getEl('cyq-panel').classList.contains('hidden') };

    // Switch to board -> hides CYQ button and panel
    vm.runInContext(`
      state.currentSymbol = 'ths_881155';
      syncCyqControlsVisibility();
    `, ctx);
    const boardVisibility = {
      btnHidden: getEl('btn-toggle-cyq').classList.contains('hidden'),
      panelHidden: getEl('cyq-panel').classList.contains('hidden'),
    };

    // Switch back to stock but intraday -> still hidden
    vm.runInContext(`
      state.currentSymbol = '600519.SH';
      state.klinePeriod = 'intraday';
      syncCyqControlsVisibility();
    `, ctx);
    const intradayVisibility = {
      btnHidden: getEl('btn-toggle-cyq').classList.contains('hidden'),
      panelHidden: getEl('cyq-panel').classList.contains('hidden'),
    };

    console.log(JSON.stringify({ fetchedUrls, afterOpen, afterHover, afterClose, afterReopen, boardVisibility, intradayVisibility }));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'mobile_redesign') {
  sandbox.document.body = {
    dataset: { page: 'scraping' },
    classList: {
      _s: new Set(),
      add(n) { this._s.add(n); },
      remove(n) { this._s.delete(n); },
      contains(n) { return this._s.has(n); },
    },
  };
  sandbox.requestAnimationFrame = () => {};
  sandbox.fetch = async (url) => {
    if (String(url).startsWith('/api/kline')) {
      return { ok: true, json: async () => ({ items: [] }) };
    }
    return { ok: true, json: async () => ({ items: [], boards: [], providers: [] }) };
  };
  (async () => {
    vm.runInContext(`
      tableCache.providers = [
        { name: 'tencent', state: 'healthy', total_requests: 100, success_count: 99, failure_count: 1, capabilities: { kline: true, realtime: true } },
        { name: 'eastmoney', state: 'cooldown', cooldown_remaining_sec: 45, total_requests: 10, success_count: 6, failure_count: 4, last_error: 'timeout', capabilities: { kline: true } },
      ];
      renderProvidersTable();

      state.jobsCache = [
        { job_id: 'job-1', job_type: 'kline', status: 'running', completed_items: 3, total_items: 10, failed_items: 0, message: 'syncing 600519.SH', created_at: '2026-12-23T10:00:00', finished_at: null },
        { job_id: 'job-2', job_type: 'boards', status: 'completed', completed_items: 2, total_items: 2, failed_items: 0, message: 'done', created_at: '2026-12-23T09:00:00', finished_at: '2026-12-23T09:00:04' },
      ];
      renderJobs();

      tableCache.boards = [
        { board_code: 'BK0896', board_name: '白酒', board_type: 'industry', pct_change: 2.14, leading_stock: '贵州茅台', source: 'eastmoney' },
      ];
      renderBoardsTable();

      state.activeBoardCode = 'BK0896';
      tableCache.board_members = [
        { symbol: '600519.SH', stock_name: '贵州茅台', price: 1688.0, pct_change: 1.41, industry: '白酒', source: 'eastmoney' },
      ];
      renderBoardMembersTable();
    `, ctx);

    vm.runInContext(`
      openStockSheet();
    `, ctx);
    const sheetOpened = {
      hidden: getEl('stock-sheet').classList.contains('hidden'),
      bodyLocked: sandbox.document.body.classList.contains('sheet-open'),
    };

    await vm.runInContext(`selectSymbol('600519.SH', { symbol: '600519.SH', name: '贵州茅台', market: 'SH', industry: '白酒' })`, ctx);
    const afterSelect = {
      sheetHidden: getEl('stock-sheet').classList.contains('hidden'),
      bodyLocked: sandbox.document.body.classList.contains('sheet-open'),
      mobileName: getEl('mobile-symbol-name').textContent,
      mobileCode: getEl('mobile-symbol-code').textContent,
    };

    vm.runInContext(`
      initTVChart = () => {};
      resizeTVChart = () => {};
      loadKlineWorkspace = () => {};
      loadScrapingWorkspace = () => {};
      switchPage('kline');
    `, ctx);
    const onKline = {
      bodyPage: sandbox.document.body.dataset.page,
      klineActive: getEl('mnav-kline').className.includes('bg-primary-fixed'),
      scrapingActive: getEl('mnav-scraping').className.includes('bg-primary-fixed'),
    };

    console.log(JSON.stringify({
      providersListHtml: getEl('providers-list').innerHTML,
      jobsCardsHtml: getEl('jobs-cards').innerHTML,
      boardsListHtml: getEl('boards-list').innerHTML,
      membersListHtml: getEl('board-members-list').innerHTML,
      sheetOpened,
      afterSelect,
      onKline,
    }));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'desktop_layout_and_quote_colors') {
  sandbox.window.innerHeight = 1080;
  sandbox.window.matchMedia = (q) => ({ matches: q.includes('min-width: 1024px') });
  getEl('boards-card').classList.add('hidden');
  getEl('board-members-card').classList.add('hidden');
  const stockMode = vm.runInContext(`chartLayout(1)`, ctx);

  getEl('board-members-card').classList.remove('hidden');
  const boardMode = vm.runInContext(`chartLayout(1)`, ctx);

  vm.runInContext(`
    state.currentSymbol = '000037.SZ';
    updateQuoteHeader(null, {
      open: 7.65,
      high: 7.72,
      low: 7.63,
      close: 7.68,
      volume: 21800,
      amount: 16738000,
      pct_change: 0.13,
      change_amount: 0.01,
      source: 'eastmoney',
      trade_date: '2026-12-24'
    });
  `, ctx);
  console.log(JSON.stringify({
    stockMode,
    boardMode,
    openCls: getEl('quote-open').className,
    highCls: getEl('quote-high').className,
    lowCls: getEl('quote-low').className,
    changeCls: getEl('quote-change').className,
  }));
} else if (testCase === 'sidebar_pct_sort') {
  sandbox.URLSearchParams = URLSearchParams;
  const fetched = [];
  sandbox.fetch = async (url) => {
    fetched.push(String(url));
    const u = new URL('http://localhost' + url);
    if (u.pathname === '/api/stocks') {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          items: [
            { symbol: '000026.SZ', name: '飞亚达', latest_close: 31.0, latest_pct_change: 10.01 },
          ],
          total: 1,
          has_more: false,
        }),
      };
    }
    if (u.pathname === '/api/boards') {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          boards: [
            { board_code: 'BK0100', board_name: '白酒', board_type: 'industry', pct_change: 2.5 },
          ],
          total: 1,
          has_more: false,
        }),
      };
    }
    throw new Error('unexpected url: ' + url);
  };
  (async () => {
    // Stock tab cycles '' -> 'desc' -> 'asc' -> ''
    await vm.runInContext(`loadSidebarItems('')`, ctx);
    const iconDefault = getEl('sidebar-pct-sort-icon').textContent;

    vm.runInContext(`toggleSidebarPctSort()`, ctx);
    await new Promise(r => setTimeout(r, 10));
    const iconDesc = getEl('sidebar-pct-sort-icon').textContent;

    vm.runInContext(`toggleSidebarPctSort()`, ctx);
    await new Promise(r => setTimeout(r, 10));
    const iconAsc = getEl('sidebar-pct-sort-icon').textContent;

    vm.runInContext(`toggleSidebarPctSort()`, ctx);
    await new Promise(r => setTimeout(r, 10));
    const iconReset = getEl('sidebar-pct-sort-icon').textContent;

    // Industry tab starts 'desc' and toggles to 'asc'
    vm.runInContext(`state.sidebarTab = 'industry'; updateSidebarSortIcon();`, ctx);
    const boardIconInit = getEl('sidebar-pct-sort-icon').textContent;
    vm.runInContext(`toggleSidebarPctSort()`, ctx);
    await new Promise(r => setTimeout(r, 10));
    const boardIconAsc = getEl('sidebar-pct-sort-icon').textContent;

    console.log(JSON.stringify({
      fetched,
      iconDefault,
      iconDesc,
      iconAsc,
      iconReset,
      boardIconInit,
      boardIconAsc,
    }));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'portfolio_trade_xss') {
  const hostile = {
    id: 7,
    trade_type: '<svg onload=alert(4)>',
    trade_date: '2026-12-22',
    symbol: '600519.SH',
    stock_name: '<img src=x onerror=alert(1)>',
    price: 10,
    quantity: 100,
    amount: 1000,
    fee: 5,
    sync_cash: true,
    realized_pnl: null,
    strategy_tag: '"><script>alert(2)</script>',
    note: '"><img src=x onerror=alert(3)>',
  };
  // The renderer is block-scoped inside the page script, so call it inside the VM context.
  ctx.__hostileTrades = [hostile];
  vm.runInContext('renderPortfolioRecentTrades(__hostileTrades)', ctx);
  const recent = getEl('pf-recent-trades-tbody').innerHTML;

  console.log(JSON.stringify({ recent }));
} else if (testCase === 'portfolio_holdings_xss') {
  const hostile = {
    symbol: "600519.SH' onerror='alert(1)",
    name: '<img src=x onerror=alert(2)>',
    board: 'main',
    quantity: 100,
    available_quantity: 100,
    current_price: 10,
    pct_change: 1.5,
    avg_cost: 9,
    market_value: 1000,
    position_pct: 12.3,
    today_pnl: 5,
    unrealized_pnl: 100,
    unrealized_pnl_pct: 11.1,
  };
  ctx.__hostileHoldings = [hostile];
  vm.runInContext(
    'state.portfolio.overview = { holdings: __hostileHoldings }; state.portfolio.boardFilter = "all"; renderPortfolioHoldings()',
    ctx,
  );
  const desktop = getEl('pf-holdings-tbody').innerHTML;
  const mobile = getEl('pf-holdings-mobile').innerHTML;

  // The harness has no real DOM, so read the row's data-* values back out of the rendered
  // markup (as a browser would) and build the fake click event inside the context.
  const decode = (s) => s
    .replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&');
  const desktopHtml = getEl('pf-holdings-tbody').innerHTML;
  const rowMatch = /<tr class="[^"]*" data-symbol="([^"]*)" data-name="([^"]*)">([\s\S]*?)<\/tr>/.exec(desktopHtml);
  const symbol = decode(rowMatch[1]);
  const name = decode(rowMatch[2]);
  const actions = [...rowMatch[3].matchAll(/<button type="button" data-action="([a-z]+)"([^>]*)>/g)]
    .map(b => ({ action: b[1], isHeader: b[2].includes('text-left') }));
  const fired = [];
  for (const { action } of actions) {
    vm.runInContext(
      'var __fired = [];'
      + 'var openTradeModal = (preset) => __fired.push({ type: preset.trade_type, sym: preset.symbol, name: preset.name });'
      + 'var jumpToStockKline = (sym, nm) => __fired.push({ type: "kline", sym, name: nm });'
      + 'var __action = ' + JSON.stringify(action) + ', __symbol = ' + JSON.stringify(symbol) + ', __name = ' + JSON.stringify(name) + ';'
      + 'var __row = { dataset: { symbol: __symbol, name: __name } };'
      + 'var __button = { dataset: { action: __action }, closest: (sel) => (sel === "[data-symbol]" ? __row : null) };'
      + 'handlePortfolioHoldingsClick({ target: { closest: (sel) => (sel === "button[data-action]" ? __button : null) } });',
      ctx,
    );
    fired.push(vm.runInContext('__fired[0]', ctx));
  }

  console.log(JSON.stringify({ desktop, mobile, fired, buttonCount: actions.length, hasOnclick: /onclick=/.test(desktopHtml + mobile) }));
} else if (testCase === 'provider_cookie_modal') {
  const requests = [];
  sandbox.fetch = async (url, opts = {}) => {
    requests.push({ url: String(url), method: opts.method || 'GET', body: opts.body || null });
    if (String(url) === '/api/providers/ths/cookie' && (!opts.method || opts.method === 'GET')) {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          cookie: { provider: 'ths', configured: false, source: 'none', length: 0, keys: [], masked: null, updated_at: null, file_path: '/app/data/ths_cookie.txt', file_exists: false },
          provider_health: { name: 'ths', state: 'open_cooldown', auth_blocked: true },
        }),
      };
    }
    if (String(url) === '/api/providers/ths/cookie' && opts.method === 'POST') {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          status: 'updated',
          cookie: { provider: 'ths', configured: true, source: 'file', length: 12, keys: ['v'], masked: 'v=***', updated_at: '2026-12-25T19:10:00+08:00', file_path: '/app/data/ths_cookie.txt', file_exists: true },
          provider_health: { name: 'ths', state: 'healthy', auth_blocked: false },
        }),
      };
    }
    if (String(url) === '/api/providers/status') {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          providers: [
            { name: 'ths', state: 'healthy', auth_blocked: false, total_requests: 1, success_count: 1, failure_count: 0, capabilities: { boards: true }, cookie: { provider: 'ths', configured: true, source: 'file', length: 12, keys: ['v'], masked: 'v=***' } },
          ],
        }),
      };
    }
    return { ok: true, status: 200, json: async () => ({}) };
  };
  (async () => {
    vm.runInContext(`
      tableCache.providers = [
        { name: 'ths', state: 'open_cooldown', auth_blocked: true, cooldown_remaining_sec: 300, total_requests: 2, success_count: 0, failure_count: 2, last_error: '403', capabilities: { boards: true }, cookie: { provider: 'ths', configured: false, source: 'none', length: 0, keys: [], masked: null } },
        { name: 'eastmoney', state: 'healthy', auth_blocked: false, total_requests: 5, success_count: 5, failure_count: 0, capabilities: { kline: true } },
      ];
      renderProvidersTable();
    `, ctx);
    const beforeDesktop = getEl('providers-tbody').innerHTML;
    const beforeMobile = getEl('providers-list').innerHTML;
    await vm.runInContext(`openCookieModal('ths')`, ctx);
    const modalOpen = !getEl('cookie-modal').classList.contains('hidden');
    const statusBefore = getEl('cm-status-box').innerHTML;
    getEl('cm-cookie-input').value = 'Cookie: v=' + testCookieValue;
    await vm.runInContext(`submitCookieForm({ preventDefault() {} })`, ctx);
    const inputCleared = getEl('cm-cookie-input').value === '';
    const msgText = getEl('cm-msg').textContent;
    const afterDesktop = getEl('providers-tbody').innerHTML;
    console.log(JSON.stringify({ beforeDesktop, beforeMobile, modalOpen, statusBefore, inputCleared, msgText, afterDesktop, requests }));
  })();
} else if (testCase === 'market_dashboard') {
  const results = {};
  vm.runInContext(`
    results = {};
  `, ctx);
  vm.runInContext(`
    renderMarketIndicesGrid([
      {
        symbol: '000001.SH',
        name: '上证指数<img src=x onerror=alert(1)>',
        market: 'SH',
        price: 3355.25,
        pct_change: 1.05,
        change_amount: 34.8,
        amount: 520000000000,
        sparkline: [{ trade_date: '2026-12-24', close: 3320 }, { trade_date: '2026-12-25', close: 3355.25 }]
      }
    ]);
    renderMarketBreadth(
      {
        trade_date: '2026-12-25',
        up_count: 3500,
        down_count: 1400,
        flat_count: 100,
        total_count: 5000,
        advance_ratio: 70.0,
        limit_up_count: 88,
        limit_down_count: 6,
        up_over_5_count: 260,
        down_over_5_count: 42,
        median_pct_change: 0.95,
        total_amount: 1650000000000,
        sh_amount: 720000000000,
        sz_amount: 910000000000,
        bj_amount: 20000000000,
        amount_delta: 120000000000,
        amount_delta_pct: 7.84,
        above_ma20_ratio: 62.5,
        above_ma60_ratio: 54.0,
        distribution: { '0~3%': 2100, '-3~0%': 900, '>9%': 88 },
        source: 'realtime'
      },
      []
    );
    renderMarketValuations([
      {
        symbol: '000300.SH',
        name: '沪深300<script>bad()</script>',
        pe_ttm: 12.1,
        pb: 1.35,
        dividend_yield: 2.95,
        roe: 11.2,
        active_pe_percentile: 18.2,
        active_pb_percentile: 14.5,
        valuation_zone: 'undervalued',
        trade_date: '2026-12-25',
        source: 'danjuan'
      }
    ]);
    renderIndexSidebar([
      { symbol: '000001.SH', name: '上证指数', market: 'SH', price: 3355.25, pct_change: 1.05 }
    ]);
  `, ctx);
  results.indicesHtml = getEl('market-indices-grid').innerHTML;
  results.distHtml = getEl('market-dist-chart').innerHTML;
  results.totalAmount = getEl('mb-total-amount').textContent;
  results.limitUp = getEl('mb-limit-up').textContent;
  results.valHtml = getEl('market-valuation-tbody').innerHTML;
  results.sidebarHtml = getEl('stock-list').innerHTML;
  results.isIdxSh = vm.runInContext("isIndexSymbol('000001.SH')", ctx);
  results.isIdxSzStock = vm.runInContext("isIndexSymbol('000001.SZ')", ctx);
  results.isIdxBj = vm.runInContext("isIndexSymbol('899050.BJ')", ctx);
  console.log(JSON.stringify(results));
} else if (testCase === 'market_request_guards') {
  const pending = [];
  sandbox.URLSearchParams = URLSearchParams;
  sandbox.fetch = (url) => new Promise((resolve) => {
    const range = new URL('http://localhost' + url).searchParams.get('range');
    pending.push(() => resolve({ ok: true, status: 200, json: async () => ({ range, indices: [] }) }));
  });
  sandbox.settleMarketRequest = (index) => pending[index]();

  (async () => {
    const outcome = await vm.runInContext(`
      (async () => {
        switchPage = () => {};
        openIndexInKline('000001.SH', '上证指数', 'SH');
        const tabs = { sidebarTab: state.sidebarTab, sidebarStateTab: state.sidebarState.tab };
        // Range 3m request in flight; the user switches to 1y before it answers.
        const stale = loadMarketWorkspace();
        state.market.range = '1y';
        const latest = loadMarketWorkspace();
        // The newer request answers first, then the stale one arrives late.
        settleMarketRequest(1);
        await latest;
        const afterLatest = state.market.overview.range;
        settleMarketRequest(0);
        await stale;
        return { tabs, afterLatest, afterStale: state.market.overview.range };
      })()
    `, ctx);
    console.log(JSON.stringify(outcome));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'sync_trigger_periods') {
  const requests = [];
  sandbox.syncRequests = requests;
  sandbox.loadScrapingWorkspace = () => {};
  sandbox.document.querySelectorAll = (selector) => {
    if (selector === '.sync-period:checked') {
      return (requests.length < 2 ? ['1d', '1w'] : []).map(value => ({ value }));
    }
    return [];
  };
  sandbox.fetch = async (url, options) => {
    requests.push({ body: JSON.parse(options.body) });
    return { ok: true, status: 200, json: async () => ({ status: 'completed' }) };
  };

  (async () => {
    const outcome = await vm.runInContext(`
      (async () => {
        selectSyncAction('market_overview');
        await triggerSync();
        selectSyncAction('index_kline');
        await triggerSync();
        // index_kline 仍未勾选任何周期时应由前端拦截，不会发出请求。
        await triggerSync();
        return syncRequests.map(r => r.body);
      })()
    `, ctx);
    console.log(JSON.stringify(outcome));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'pct_axis_scale_sync') {
  // Fake Lightweight Charts: record setData / applyOptions / fitContent so axis alignment can be
  // asserted without a canvas. Every series option is captured so autoscaleInfoProvider results
  // can be read back.
  const calls = { fitContent: 0, setData: {} };
  const seriesList = [];
  const mkSeries = opts => {
    const series = {
      options: Object.assign({}, opts || {}),
      data: [],
      setData(d) { calls.setData[this.tag] = (calls.setData[this.tag] || 0) + 1; this.data = d; },
      applyOptions(o) { Object.assign(this.options, o); },
      createPriceLine() { return {}; },
      removePriceLine() {},
      priceToCoordinate() { return null; },
    };
    seriesList.push(series);
    return series;
  };
  const priceScales = {};
  sandbox.requestAnimationFrame = fn => setTimeout(fn, 0);
  sandbox.LightweightCharts = {
    ColorType: { Solid: 'solid' },
    CrosshairMode: { Normal: 0 },
    LineStyle: { Dashed: 2, Dotted: 1 }
  };
  sandbox.LightweightCharts.createChart = () => {
    const chart = {
      range: null,
      addCandlestickSeries: o => mkSeries(o),
      addLineSeries: o => mkSeries(o),
      addAreaSeries: o => mkSeries(o),
      addHistogramSeries: o => mkSeries(o),
      timeScale() {
        return {
          getVisibleLogicalRange: () => chart.range,
          setVisibleLogicalRange(r) { chart.range = r; },
          applyOptions() {},
          subscribeVisibleLogicalRangeChange() {},
          fitContent() { calls.fitContent += 1; },
        };
      },
      priceScale(id) {
        return priceScales[id] || (priceScales[id] = { options: {}, applyOptions(o) { Object.assign(this.options, o); } });
      },
      applyOptions() {},
      subscribeCrosshairMove() {},
    };
    return chart;
  };

  sandbox.uiCalls = calls;
  sandbox.priceScales = priceScales;

  const outcome = vm.runInContext(`
    (() => {
      initTVChart();
      const pct = pctAxisSeries;
      pct.tag = 'pct';
      intradayPriceSeries.tag = 'price';
      const out = {};
      state.pctAxisVisible = true;
      state.klinePeriod = 'day';

      // 200 daily bars around 10; MA20 and the BOLL bands sit far outside the candle range.
      const items = [];
      for (let i = 0; i < 200; i++) {
        const month = String(Math.floor(i / 28) + 1).padStart(2, '0');
        const day = String((i % 28) + 1).padStart(2, '0');
        items.push({
          trade_date: \`2025-\${month}-\${day}\`, open: 10, high: 10.5, low: 9.5, close: 10,
          volume: 1, ma5: 10, ma10: 10, ma20: 14, ma60: 10, boll_upper: 15, boll_lower: 5
        });
      }
      const setDataCalls = () => uiCalls.setData.pct || 0;

      updateChartSeries(items);
      out.loaded = { bounds: { ...klineZeroBounds } };

      // 1. Same first visible bar => same base => the percentage series is not rebuilt.
      tvChart.range = { from: 0, to: 80 };
      let before = setDataCalls();
      updateKlinePctAxis();
      out.panSameBase = { bounds: { ...klineZeroBounds }, rebuilt: setDataCalls() > before };

      // 2. A different first visible bar is the same price here, so use a pan whose base differs.
      items[100].close = 12; items[100].high = 12.5; items[100].low = 11.5;
      updateChartSeries(items);
      before = setDataCalls();
      tvChart.range = { from: 100, to: 170 };
      updateKlinePctAxis();
      out.panNewBase = { base: klineZeroBasePrice, rebuilt: setDataCalls() > before };

      // 3. BOLL on => bounds widen to the bands; BOLL off => extra padding is dropped.
      tvChart.range = { from: 0, to: 99 };
      updateKlinePctAxis();
      out.boll = { before: { ...klineZeroBounds } };
      toggleBoll();
      out.boll.on = { ...klineZeroBounds };
      toggleBoll();
      out.boll.off = { ...klineZeroBounds };

      // 4. With no BOLL, a visible MA outside the candles is part of the bounds; hiding it
      //    shrinks them again.
      out.ma = {};
      toggleMA(20);
      out.ma.hidden = { ...klineZeroBounds };
      toggleMA(20);
      out.ma.visible = { ...klineZeroBounds };

      // 5. Intraday ±% toggle must not re-render the price series or refit the view.
      state.klinePeriod = 'intraday';
      const intraday = items.map((b, i) => ({
        trade_date: '2025-03-01', trade_time: \`09:\${String(30 + (i % 20)).padStart(2, '0')}\`,
        price: 10 + (i % 5) * 0.1, avg_price: 10, volume: 1, prev_close: 10
      }));
      updateIntradayChartSeries(intraday);
      out.intradayLoaded = { leftAxisVisible: priceScales.left.options.visible, pctVisible: pct.options.visible };
      const priceBefore = uiCalls.setData.price;
      const fitBefore = uiCalls.fitContent;
      togglePctAxis();
      out.intradayToggleOff = {
        priceRedrawn: uiCalls.setData.price !== priceBefore,
        fitContent: uiCalls.fitContent - fitBefore,
        leftAxisVisible: priceScales.left.options.visible,
        pctVisible: pct.options.visible
      };
      togglePctAxis();
      out.intradayToggleOn = {
        priceRedrawn: uiCalls.setData.price !== priceBefore,
        fitContent: uiCalls.fitContent - fitBefore,
        leftAxisVisible: priceScales.left.options.visible,
        pctVisible: pct.options.visible
      };

      // 6. Switching K-line <-> intraday clears the percentage series before new data is set,
      //    so business-day and timestamp points never coexist.
      state.klinePeriod = 'day';
      const order = [];
      const origSetData = pct.setData.bind(pct);
      pct.setData = function (d) { order.push(d.length ? 'data' : 'clear'); return origSetData(d); };
      updateChartSeries(items);
      const klineOrder = order.slice();
      order.length = 0;
      state.klinePeriod = 'intraday';
      updateIntradayChartSeries([]);
      out.modeSwitch = { kline: klineOrder.slice(0, 2), intraday: order.slice(0, 2) };
      pct.setData = origSetData;
      return out;
    })()
  `, ctx);
  console.log(JSON.stringify(outcome));
} else if (testCase === 'market_breadth_linkage') {
  let crosshairHandler = null;
  let clickHandler = null;
  let lastAmtData = [];
  let lastLineData = [];
  let lastMarkers = [];

  sandbox.requestAnimationFrame = () => {};
  sandbox.initTVChart = () => {};
  sandbox.resizeTVChart = () => {};
  sandbox.LightweightCharts = {
    createChart() {
      return {
        addHistogramSeries() {
          return {
            setData(d) { lastAmtData = d; }
          };
        },
        addLineSeries() {
          return {
            setData(d) { lastLineData = d; },
            setMarkers(m) { lastMarkers = m; }
          };
        },
        subscribeCrosshairMove(cb) { crosshairHandler = cb; },
        subscribeClick(cb) { clickHandler = cb; },
        timeScale() { return { fitContent() {} }; },
        applyOptions() {}
      };
    }
  };

  const out = vm.runInContext(`
    (() => {
      const day1 = {
        trade_date: '2026-12-24',
        up_count: 1200,
        down_count: 3700,
        flat_count: 100,
        total_count: 5000,
        advance_ratio: 24.0,
        limit_up_count: 28,
        limit_down_count: 45,
        up_over_5_count: 80,
        down_over_5_count: 320,
        median_pct_change: -1.42,
        total_amount: 1120000000000,
        sh_amount: 480000000000,
        sz_amount: 620000000000,
        bj_amount: 20000000000,
        amount_delta: -90000000000,
        amount_delta_pct: -7.44,
        above_ma20_ratio: 38.5,
        above_ma60_ratio: 44.2,
        distribution: { '<-9%': 45, '-3~0%': 2100, '0~3%': 800, '>9%': 28 },
        source: 'kline'
      };
      const day2 = {
        trade_date: '2026-12-25',
        up_count: 3800,
        down_count: 1100,
        flat_count: 100,
        total_count: 5000,
        advance_ratio: 76.0,
        limit_up_count: 92,
        limit_down_count: 4,
        up_over_5_count: 290,
        down_over_5_count: 30,
        median_pct_change: 1.25,
        total_amount: 1650000000000,
        sh_amount: 720000000000,
        sz_amount: 910000000000,
        bj_amount: 20000000000,
        amount_delta: 530000000000,
        amount_delta_pct: 47.32,
        above_ma20_ratio: 64.0,
        above_ma60_ratio: 56.8,
        distribution: { '<-9%': 4, '-3~0%': 820, '0~3%': 2400, '>9%': 92 },
        source: 'realtime'
      };
      state.market.overview = { latest_breadth: day2, breadth_series: [day1, day2] };
      renderMarketBreadth(day2, [day1, day2]);

      const snap = () => ({
        date: document.getElementById('market-breadth-date').textContent,
        up: document.getElementById('mb-up-count').textContent,
        limitUp: document.getElementById('mb-limit-up').textContent,
        totalAmount: document.getElementById('mb-total-amount').textContent,
        distHtml: document.getElementById('market-dist-chart').innerHTML,
        resetHidden: document.getElementById('btn-breadth-reset').classList.contains('hidden'),
        prevDisabled: Boolean(document.getElementById('btn-breadth-prev').disabled),
        nextDisabled: Boolean(document.getElementById('btn-breadth-next').disabled),
        readout: document.getElementById('mb-dist-readout').textContent
      });

      const initial = snap();

      // Hover day1 on trend chart (business day object format)
      handleMarketBreadthCrosshair({ time: { year: 2026, month: 12, day: 24 } });
      const hoveredDay1 = snap();

      // Leave chart -> reverts to day2
      handleMarketBreadthCrosshair({ time: undefined });
      const afterLeave = snap();

      // Click day1 -> pins day1
      handleMarketBreadthChartClick({ time: '2026-12-24' });
      const pinnedDay1 = snap();

      // Hover day2 while day1 is pinned, then leave -> returns to pinned day1
      handleMarketBreadthCrosshair({ time: '2026-12-25' });
      const previewDay2WhilePinned = snap();
      handleMarketBreadthCrosshair({});
      const afterLeaveWhilePinned = snap();

      // Hover/toggle distribution group & bucket readouts on pinned day1
      hoverBreadthDistGroup('down5');
      const readoutHoverGroup = document.getElementById('mb-dist-readout').textContent;
      clearBreadthDistHover();
      toggleBreadthDistBucket('<-9%');
      const readoutPinnedBucket = document.getElementById('mb-dist-readout').textContent;
      const jumpedAfterBucket = { page: state.page, stockPctFilter: state.stockPctFilter, sidebarTab: state.sidebarTab };
      clearBreadthDistHover();
      const readoutAfterClearHover = document.getElementById('mb-dist-readout').textContent;
      toggleBreadthDistBucket('<-9%');

      // Step forward back to latest day2, then step back and reset
      stepMarketBreadthDate(1);
      const afterStepForward = snap();
      stepMarketBreadthDate(-1);
      const afterStepBack = snap();
      resetMarketBreadthDate();
      const afterReset = snap();

      // Switch breadth line metric to above_ma60_ratio
      setBreadthLineMetric('above_ma60_ratio');

      return {
        initial,
        hoveredDay1,
        afterLeave,
        pinnedDay1,
        previewDay2WhilePinned,
        afterLeaveWhilePinned,
        readoutHoverGroup,
        readoutPinnedBucket,
        readoutAfterClearHover,
        jumpedAfterBucket,
        afterStepForward,
        afterStepBack,
        afterReset
      };
    })()
  `, ctx);
  out.hasCrosshairSub = typeof crosshairHandler === 'function';
  out.hasClickSub = typeof clickHandler === 'function';
  out.lineAfterMa60 = lastLineData;
  out.markersAfterReset = lastMarkers;

  // Verify markers & bar highlight while pinned
  vm.runInContext("handleMarketBreadthChartClick({ time: '2026-12-24' });", ctx);
  out.markersWhenPinned = lastMarkers;
  out.amtColorsWhenPinned = lastAmtData.map(d => ({ time: d.time, color: d.color }));

  // Fallback path: breadthSeries empty, overview.breadth_series still renders
  vm.runInContext(`
    state.market.breadthSeries = [];
    setBreadthLineMetric('advance_ratio');
  `, ctx);
  out.lineAfterFallback = lastLineData;

  console.log(JSON.stringify(out));
} else if (testCase === 'shortline_jump_stock_name') {
  const fetchedUrls = [];
  sandbox.URLSearchParams = URLSearchParams;
  sandbox.requestAnimationFrame = (cb) => cb();
  sandbox.fetch = async (url) => {
    fetchedUrls.push(url);
    const u = new URL('http://localhost' + url);
    if (u.pathname === '/api/boards') {
      return { ok: true, status: 200, json: async () => ({ boards: [], count: 0, total: 0, has_more: false }) };
    }
    if (u.pathname === '/api/stocks') {
      const q = u.searchParams.get('q') || '';
      if (q === '300750.SZ') {
        return {
          ok: true,
          status: 200,
          json: async () => ({
            items: [{ symbol: '300750.SZ', name: '宁德时代', market: 'SZ', board: 'chinext', industry: '电池' }],
            count: 1,
            total: 1,
            has_more: false
          })
        };
      }
      // First page of sidebar intentionally omits 002101.SZ (like a real 5,000-stock universe)
      return {
        ok: true,
        status: 200,
        json: async () => ({
          items: [{ symbol: '600519.SH', name: '贵州茅台', market: 'SH', industry: '白酒' }],
          count: 1,
          total: 5000,
          has_more: true
        })
      };
    }
    if (u.pathname === '/api/kline') {
      const sym = u.searchParams.get('symbol');
      return {
        ok: true,
        status: 200,
        json: async () => ({
          symbol: sym,
          items: [{
            trade_date: '2026-12-25',
            open: 10.66,
            high: 10.66,
            low: 10.66,
            close: 10.66,
            volume: 100000,
            amount: 106600000,
            pct_change: 10.01,
            change_amount: 0.97,
            source: 'eastmoney'
          }]
        })
      };
    }
    if (u.pathname === '/api/cyq') {
      return { ok: true, status: 200, json: async () => ({ items: [], distribution: [] }) };
    }
    throw new Error('unexpected url: ' + url);
  };

  (async () => {
    const out = await vm.runInContext(`
      (async () => {
        initTVChart = () => {};
        resizeTVChart = () => {};
        state.cyqVisible = false;
        state.sidebarTab = 'index';
        state.sidebarState.tab = 'index';
        state.currentSymbol = '600519.SH';
        state.currentStockMeta = { symbol: '600519.SH', name: '贵州茅台', market: 'SH', industry: '白酒' };

        renderShortlineOverview({
          trade_date: '2026-12-25',
          available_dates: ['2026-12-25'],
          market_stat: { limit_up_count: 10, limit_down_count: 1, highest_ladder: 4, lianban_count: 3, touched_count: 2, up_count: 3000, down_count: 1500 },
          theme_strength: [
            { rank: 1, topic_id: '1034', topic_name: '商业航天', limit_up_count: 5, highest_ladder_level: 4, lianban_count: 2, total_seal_amount: 500000000, leader_symbol: '002101.SZ', leader_name: '广东鸿图', leader_ladder_level: 4 }
          ],
          limit_ladder: [
            { symbol: '002101.SZ', stock_name: '广东鸿图', ladder_level: 4, limit_board_text: '4天4板', limit_status: 'sealed', seal_amount: 219323104 },
            { symbol: '000002.SZ', stock_name: '测试"引号<img src=x>', ladder_level: 1, limit_board_text: '首板', limit_status: 'sealed', seal_amount: 10000000 }
          ]
        });

        const ladderHtml = document.getElementById('sl-ladder-container').innerHTML;
        const themeHtml = document.getElementById('sl-theme-tbody').innerHTML;

        // Jump from ladder with symbol + stock_name
        openShortlineSymbol('002101.SZ', '广东鸿图');
        // Allow async tasks in loadKlineWorkspace to settle
        await new Promise(r => setTimeout(r, 20));
        const afterLadderJump = {
          page: state.page,
          sidebarTab: state.sidebarTab,
          sidebarStateTab: state.sidebarState.tab,
          currentSymbol: state.currentSymbol,
          quoteName: document.getElementById('quote-name').textContent,
          quoteSymbol: document.getElementById('quote-symbol').textContent,
          mobileName: document.getElementById('mobile-symbol-name').textContent,
          mobileCode: document.getElementById('mobile-symbol-code').textContent
        };

        // Jump without a stock name -> resolves real name via /api/stocks fallback
        openShortlineSymbol('300750.SZ');
        await new Promise(r => setTimeout(r, 20));
        const afterNamelessJump = {
          currentSymbol: state.currentSymbol,
          quoteName: document.getElementById('quote-name').textContent,
          mobileName: document.getElementById('mobile-symbol-name').textContent,
          industry: document.getElementById('quote-industry').textContent
        };

        return { ladderHtml, themeHtml, afterLadderJump, afterNamelessJump };
      })()
    `, ctx);
    out.fetchedUrls = fetchedUrls;
    console.log(JSON.stringify(out));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else if (testCase === 'pct_filter_empty_clear') {
  sandbox.URLSearchParams = URLSearchParams;
  const fetchedUrls = [];
  sandbox.fetch = async (url) => {
    fetchedUrls.push(url);
    const u = new URL('http://localhost' + url);
    if (u.pathname === '/api/stocks') {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          items: [{ symbol: '600519.SH', name: '贵州茅台', latest_close: 1500, latest_pct_change: 0.5 }],
          total: 1,
          has_more: false,
        })
      };
    }
    throw new Error('unexpected url: ' + url);
  };

  (async () => {
    vm.runInContext(`
      state.sidebarTab = 'stock';
      state.stockPctFilter = '>9%';
      showChartEmpty('当前筛选无匹配个股', '涨跌分布筛选「>9%」未命中任何个股，请调整筛选条件。');
    `, ctx);
    await vm.runInContext('clearStockPctFilter()', ctx);
    await new Promise(resolve => setTimeout(resolve, 0));
    console.log(JSON.stringify({
      hidden: getEl('chart-empty-overlay').classList.contains('hidden'),
      title: getEl('chart-empty-title').textContent,
      desc: getEl('chart-empty-desc').textContent,
      fetchedUrls,
    }));
  })().catch(err => {
    console.error(err);
    process.exit(1);
  });
} else {
  throw new Error('Unknown testCase: ' + testCase);
}
"""


def _run_ui_case(case_name: str, *script_args: str) -> dict:
    node = shutil.which("node")
    if not node:
        pytest.skip("node is not available in PATH")
    proc = subprocess.run(
        [node, "-e", NODE_RUNNER, str(INDEX_HTML), case_name, INIT_MARKER, *script_args],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(proc.stdout)


def test_sidebar_price_and_pct_fallback_priority():
    out = _run_ui_case("sidebar_fallback")["html"]
    buttons = re.findall(r"<button[\s\S]*?</button>", out)
    assert len(buttons) == 4

    # Realtime quote takes precedence over latest_close / latest_pct_change
    assert "600519.SH" in buttons[0]
    assert ">1,510.25<" in buttons[0]
    assert ">+1.85%<" in buttons[0]
    assert ">1,480.00<" not in buttons[0]

    # Falls back to latest_close / latest_pct_change when realtime fields are null
    assert "000001.SZ" in buttons[1]
    assert "11.42" in buttons[1]
    assert "-1.23%" in buttons[1]

    # Displays '--' when both realtime and latest_* are missing
    assert "601318.SH" in buttons[2]
    assert buttons[2].count(">--<") == 2

    # Zero realtime values are rendered numerically rather than falling back
    assert "300750.SZ" in buttons[3]
    assert ">0.00<" in buttons[3]
    assert ">0.00%<" in buttons[3]
    assert "200.00" not in buttons[3]


def test_quote_amount_displays_dash_for_zero_or_null():
    out = _run_ui_case("quote_amount")
    assert out["zeroAmount"] == "-"
    assert out["nullAmount"] == "-"
    assert out["barZeroAmount"] == "-"
    assert out["positiveAmountYi"] == "1.50亿"
    assert out["positiveAmountWan"] == "25.0万"


def test_boards_table_updown_falls_back_to_stock_count():
    out = _run_ui_case("boards_updown")["html"]
    rows = re.findall(r"<tr[\s\S]*?</tr>", out)
    assert len(rows) == 4

    by_code = {}
    for row in rows:
        m = re.search(r"BK\d{4}", row)
        assert m is not None
        by_code[m.group(0)] = row

    # Present up/down counts take precedence over stock_count
    assert '<span class="text-up">18</span>/<span class="text-down">4</span>' in by_code["BK0001"]
    assert "25家" not in by_code["BK0001"]

    # Missing up/down falls back to stock_count
    assert '<span class="text-on-surface-variant">42家</span>' in by_code["BK0002"]

    # Missing up/down and stock_count displays '-'
    assert re.search(r"<td[^>]*>-</td>", by_code["BK0003"]) is not None
    assert "家" not in by_code["BK0003"]

    # Partial up_count defaults missing down_count to 0
    assert '<span class="text-up">9</span>/<span class="text-down">0</span>' in by_code["BK0004"]
    assert "15家" not in by_code["BK0004"]


def test_index_html_has_no_external_asset_references():
    html = INDEX_HTML.read_text(encoding="utf-8")
    asset_refs = re.findall(
        r"""<(?:script|link)\b[^>]*?\b(?:src|href)=["']([^"']+)["']""",
        html,
        flags=re.IGNORECASE,
    )
    assert asset_refs
    assert "/static/fonts.css" in asset_refs
    assert "/static/tailwindcss.js" in asset_refs
    assert "/static/lightweight-charts.standalone.production.js" in asset_refs
    for ref in asset_refs:
        assert ref.startswith("/static/"), f"asset must be served locally: {ref}"
    for domain in ("fonts.googleapis.com", "fonts.gstatic.com", "cdn.tailwindcss.com", "unpkg.com"):
        assert domain not in html


def test_sidebar_loads_complete_stocks_industry_and_concept_lists():
    out = _run_ui_case("sidebar_pagination")

    first = out["afterFirstStock"]
    assert first["countText"] == "5 只"
    assert first["loaded"] == 2
    assert first["hasMore"] is True
    assert "已加载 2 / 5 只" in first["footer"]
    assert "加载更多" in first["footer"]
    assert "加载全部" in first["footer"]

    all_stock = out["afterAllStock"]
    assert all_stock["countText"] == "5 只"
    assert all_stock["loaded"] == 5
    assert all_stock["hasMore"] is False
    assert "已展示全部 5 只" in all_stock["footer"]
    assert len(re.findall(r"<button[\s\S]*?</button>", all_stock["html"])) == 5

    all_ind = out["afterAllIndustry"]
    assert all_ind["countText"] == "3 个"
    assert all_ind["loaded"] == 3
    assert "已展示全部 3 个" in all_ind["footer"]
    assert "BK0102" in all_ind["html"]

    all_con = out["afterAllConcept"]
    assert all_con["countText"] == "3 个"
    assert all_con["loaded"] == 3
    assert "已展示全部 3 个" in all_con["footer"]
    assert "BK0202" in all_con["html"]


def test_sidebar_stale_auto_select_does_not_reselect_board():
    """乱序返回的旧板块列表响应不得覆盖用户已手动切换的板块。"""
    out = _run_ui_case("sidebar_auto_select_race")

    assert out["active"] == "BK0102"
    assert out["finalSeq"] == out["seqAtUserPick"]


def test_sidebar_non_append_failure_clears_stale_cache_and_totals():
    """验证非分页追加场景下加载失败会清空旧缓存并重置总数显示。"""
    out = _run_ui_case("sidebar_failure")
    for key in ("stockFailure", "boardFailure"):
        result = out[key]
        assert result["loaded"] == 0
        assert result["countText"] == "-"
        assert "加载失败: network down" in result["html"]
        assert result["footer"] == ""


def test_intraday_chart_display_date_filter_and_sync():
    """验证分时图表渲染、日期筛选、空状态提示、手动刷新及板块代码识别。"""
    out = _run_ui_case("intraday_display")
    assert out["statIntraday"] == "240"

    loaded = out["loaded"]
    assert loaded["priceCount"] == 2
    assert loaded["avgCount"] == 2
    assert loaded["volCount"] == 2
    # 2026-12-21 09:30 and 09:31 UTC timestamps are 60 seconds apart
    assert loaded["secondTs"] - loaded["firstTs"] == 60
    assert loaded["prevCloseLines"] == 1
    assert loaded["prevClosePrice"] == 1500.0
    assert loaded["candleVisible"] is False
    assert loaded["intraVisible"] is True
    assert loaded["quotePrice"] == "¥1,515.00"
    assert loaded["quoteHigh"] == "1,515.00"
    assert loaded["quoteLow"] == "1,510.00"
    assert loaded["quotePrev"] == "1,500.00"
    assert "09:31" in loaded["legendHtml"]
    assert "1,512.50" in loaded["legendHtml"]
    assert "09:30" in loaded["tableHtml"]
    assert "同花顺" in loaded["tableHtml"]
    assert "2026-12-21" in loaded["dateBadge"]
    assert loaded["syncLabel"] == "同步最新分时"

    assert "暂无 贵州茅台 本地分时数据" in out["emptyState"]["title"]
    assert "2026-12-18" in out["emptyState"]["desc"]

    after_sync = out["afterSync"]
    assert after_sync["intradayDate"] == ""
    assert "分时同步完成" in after_sync["toast"]
    assert "/api/intraday?symbol=600519.SH&refresh=true" in after_sync["fetchedUrls"]

    assert out["boardChecks"] == {
        "em": True,
        "emPref": True,
        "ths": True,
        "bk": True,
        "stock": False,
    }


def test_board_members_section_replaces_boards_table_and_sidebar_fallback():
    """行业/概念板块下方展示成分股列表，左侧板块行支持最新指数兜底且高度与右侧对齐。"""
    out = _run_ui_case("board_members_view")

    # Left sidebar renders latest_close fallback when leading_stock is null, and leading_stock when present
    assert "3,920.86" in out["sidebarHtml"]
    assert "+2.32%" in out["sidebarHtml"]
    assert "中航西飞" in out["sidebarHtml"]
    assert "+1.50%" in out["sidebarHtml"]

    # Concept tab hides boards card and shows constituent stocks card
    assert out["conceptVisibility"] == {"boardsHidden": True, "membersHidden": False}

    # Selecting a board populates the constituent stocks table
    sel = out["afterSelectBoard"]
    assert "新能源汽车 (ths_300008) 成分股列表" in sel["title"]
    assert sel["count"] == "共 2 只"
    assert "中国宝安" in sel["tbody"]
    assert "000009.SZ" in sel["tbody"]
    assert "+5.00%" in sel["tbody"]
    assert "新能源" in sel["tbody"]
    assert sel["backBoardHidden"] is True

    # Searching constituent stocks filters rows and updates count
    assert out["afterSearch"]["count"] == "1 / 2 只"
    assert "中国宝安" in out["afterSearch"]["tbody"]
    assert "深科技" not in out["afterSearch"]["tbody"]

    # Clicking a constituent stock keeps members card visible and shows return-to-board button
    assert out["afterSelectMember"] == {
        "boardsHidden": True,
        "membersHidden": False,
        "backBoardHidden": False,
    }

    # Switching back to stock tab keeps industry/concept boards card hidden
    assert out["afterBackToStock"] == {"boardsHidden": True, "membersHidden": True}

    # On the stock tab a board view shows the "返回板块列表" button, which restores the boards list
    assert out["afterSelectBoardOnStockTab"] == {
        "boardsHidden": True,
        "membersHidden": False,
        "backListHidden": False,
    }
    assert out["afterReturnToBoardsList"] == {
        "boardsHidden": False,
        "membersHidden": True,
        "backListHidden": True,
    }
    # Selecting a board afterwards must not stay stuck in the boards-list state
    assert out["afterReselectBoard"] == {
        "boardsHidden": True,
        "membersHidden": False,
        "backListHidden": False,
    }

    # Sidebar container uses absolute inset-0 inside lg:relative wrapper to align with main column height
    # while doubling as a mobile bottom sheet (< lg)
    try:
        html = INDEX_HTML.read_text(encoding="utf-8")
    except OSError as exc:
        pytest.fail(f"无法读取前端页面 {INDEX_HTML}: {exc}")
    assert 'id="stock-sheet"' in html
    assert "lg:relative" in html and "lg:w-[320px]" in html and "shrink-0" in html
    assert "absolute inset-x-0 bottom-0" in html and "lg:inset-0" in html
    assert "flex-1 min-h-0 divide-y divide-outline-variant/60 overflow-y-auto" in html


def test_cyq_panel_toggle_visibility_and_hover():
    """个股日线支持开关右侧筹码分布面板，展示指标与覆盖率提示，悬停联动并在板块/分时隐藏。"""
    out = _run_ui_case("cyq_panel_view")

    after_open = out["afterOpen"]
    assert after_open["defaultCyqVisible"] is True
    assert after_open["panelHidden"] is False
    assert after_open["dateLabel"] == "2026-12-23"
    assert after_open["benefit"] == "75.25%"
    assert "1,485.00" in after_open["avgCost"]
    assert after_open["qualityHidden"] is False
    assert "71.4%" in after_open["qualityText"]
    assert after_open["distCount"] == 2
    assert out["afterClose"] == {"panelHidden": True}
    assert out["afterReopen"] == {"panelHidden": False}

    html = INDEX_HTML.read_text(encoding="utf-8")
    cyq_m = re.search(r'<aside id="cyq-panel" class="([^"]+)"', html)
    tbl_m = re.search(r'<div id="kline-table-wrapper" class="([^"]+)"', html)
    assert cyq_m is not None and "hidden" not in cyq_m.group(1).split()
    assert tbl_m is not None and "hidden" not in tbl_m.group(1).split()

    after_hover = out["afterHover"]
    assert after_hover["dateLabel"] == "2026-12-22"
    assert after_hover["benefit"] == "61.23%"
    assert after_hover["qualityHidden"] is True
    assert after_hover["distDate"] == "2026-12-22"

    assert out["boardVisibility"] == {"btnHidden": True, "panelHidden": True}
    assert out["intradayVisibility"] == {"btnHidden": True, "panelHidden": True}
    assert any("/api/cyq?symbol=600519.SH&adjust=qfq&limit=120" in u for u in out["fetchedUrls"])
    assert any("end=2026-12-22&limit=1" in u for u in out["fetchedUrls"])


def test_mobile_redesign_views_and_stock_sheet():
    """移动端专属卡片/列表视图、底部导航栏与选股抽屉交互正常工作。"""
    out = _run_ui_case("mobile_redesign")

    # Mobile providers list shows success rate & cooldown status
    assert "腾讯财经" in out["providersListHtml"]
    assert "99.0%" in out["providersListHtml"]
    assert "熔断 45s" in out["providersListHtml"]

    # Mobile job cards show Chinese job type, progress bar, and duration
    assert "K线同步" in out["jobsCardsHtml"]
    assert "width: 30%" in out["jobsCardsHtml"]
    assert "#job-1" in out["jobsCardsHtml"]
    assert "4.0s" in out["jobsCardsHtml"]

    # Mobile boards & members lists render colored pills
    assert "白酒" in out["boardsListHtml"]
    assert "+2.14%" in out["boardsListHtml"]
    assert "贵州茅台" in out["membersListHtml"]
    assert "+1.41%" in out["membersListHtml"]

    # Stock picker bottom sheet opens, auto-closes on select, and updates mobile header
    assert out["sheetOpened"] == {"hidden": False, "bodyLocked": True}
    assert out["afterSelect"] == {
        "sheetHidden": True,
        "bodyLocked": False,
        "mobileName": "贵州茅台",
        "mobileCode": "600519.SH",
    }

    # Bottom navigation syncs body[data-page] and active pill state
    assert out["onKline"] == {
        "bodyPage": "kline",
        "klineActive": True,
        "scrapingActive": False,
    }


def test_kline_desktop_layout_proportions_and_quote_color_coding():
    """桌面端 K 线容器不强制拉伸整页空隙，图表高度随视口响应，开高低相对昨收着色。"""
    try:
        html = INDEX_HTML.read_text(encoding="utf-8")
    except OSError as exc:
        pytest.fail(f"无法读取前端页面 {INDEX_HTML}: {exc}")
    m = re.search(r'<div id="view-kline" class="([^"]+)"', html)
    assert m is not None
    assert "flex-1" not in m.group(1).split()
    assert "max-w-[1760px]" in m.group(1)

    out = _run_ui_case("desktop_layout_and_quote_colors")
    assert out["stockMode"]["totalH"] == 620
    assert out["boardMode"]["totalH"] == 540
    assert "text-down" in out["openCls"]
    assert "text-up" in out["highCls"]
    assert "text-down" in out["lowCls"]
    assert "bg-up-bg/75" in out["changeCls"]


def test_sidebar_pct_change_header_sort():
    """左侧列表涨跌幅表头支持排序切换并透传 sort_by/sort_dir 到后端接口。"""
    html = INDEX_HTML.read_text(encoding="utf-8")
    assert 'id="sidebar-pct-sort-btn"' in html
    assert 'onclick="toggleSidebarPctSort()"' in html

    out = _run_ui_case("sidebar_pct_sort")
    assert out["iconDefault"] == "⇅"
    assert out["iconDesc"] == "↓"
    assert out["iconAsc"] == "↑"
    assert out["iconReset"] == "⇅"
    assert out["boardIconInit"] == "↓"
    assert out["boardIconAsc"] == "↑"
    assert any("sort_by=pct_change&sort_dir=desc" in u for u in out["fetched"] if "/api/stocks" in u)
    assert any("sort_by=pct_change&sort_dir=asc" in u for u in out["fetched"] if "/api/stocks" in u)
    assert any("sort_by=pct_change&sort_dir=asc" in u for u in out["fetched"] if "/api/boards" in u)


def test_portfolio_recent_trades_escapes_user_supplied_text():
    out = _run_ui_case("portfolio_trade_xss")
    html = out["recent"]
    # Raw markup from trade_type / note / strategy_tag / stock_name must never reach the DOM.
    assert "<svg" not in html
    assert "<img" not in html
    assert "<script>" not in html
    assert "&lt;svg onload=alert(4)&gt;" in html
    assert "&lt;img src=x onerror=alert(1)&gt;" in html
    assert "&lt;script&gt;alert(2)&lt;/script&gt;" in html
    # The title attribute stays intact: its quotes are escaped rather than stripped.
    assert 'title="&quot;&gt;&lt;img src=x onerror=alert(3)&gt;"' in html


def test_portfolio_holdings_escapes_text_and_keeps_handlers_off_the_markup():
    """Holdings rows and mobile cards escape stock names/symbols and never build inline handlers."""
    out = _run_ui_case("portfolio_holdings_xss")
    hostile_symbol = "600519.SH' onerror='alert(1)"

    for markup in (out["desktop"], out["mobile"]):
        # Raw text is escaped wherever it is rendered, as text and as an attribute value.
        assert "<img src=x onerror=alert(2)>" not in markup
        assert "&lt;img src=x onerror=alert(2)&gt;" in markup
        assert "onerror='alert(1)" not in markup
        assert "onerror=&#39;alert(1)" in markup
        # No row value is ever interpolated into an inline handler.
        assert "onclick=" not in markup
    assert out["hasOnclick"] is False

    # Four buttons per desktop row (buy, sell, kline, and the name in the header cell), and
    # each action fires with the exact values read back from data-* attributes.
    assert out["buttonCount"] == 4
    assert sorted(out["fired"], key=lambda f: f["type"]) == [
        {"type": "buy", "sym": hostile_symbol},
        {"type": "kline", "sym": hostile_symbol, "name": "<img src=x onerror=alert(2)>"},
        {"type": "kline", "sym": hostile_symbol, "name": "<img src=x onerror=alert(2)>"},
        {"type": "sell", "sym": hostile_symbol},
    ]


def test_provider_cookie_hot_reload_modal():
    """数据源表格展示 Cookie 状态与更新按钮，弹窗提交可调用热更新接口并清空输入框。"""
    out = _run_ui_case("provider_cookie_modal", TEST_COOKIE_VALUE)
    assert "需更新 Cookie" in out["beforeDesktop"]
    assert 'data-cookie-provider="ths"' in out["beforeDesktop"]
    assert 'data-cookie-provider="eastmoney"' not in out["beforeDesktop"]
    assert 'data-cookie-provider="ths"' in out["beforeMobile"]
    assert out["modalOpen"] is True
    assert "鉴权拦截" in out["statusBefore"]
    assert out["inputCleared"] is True
    assert "热更新并生效" in out["msgText"]
    assert "Cookie:file" in out["afterDesktop"]

    post_req = next(r for r in out["requests"] if r["method"] == "POST")
    assert post_req["url"] == "/api/providers/ths/cookie"
    assert json.loads(post_req["body"]) == {
        "cookie": f"Cookie: v={TEST_COOKIE_VALUE}",
        "persist": True,
        "reset_breaker": True,
    }


def test_market_dashboard_renders_safely_and_supports_index_sidebar():
    """Verify the market dashboard HTML-escapes index/valuation text and the sidebar lists index entries."""
    out = _run_ui_case("market_dashboard")
    # XSS escaping on index names and valuation table
    assert "<img src=x onerror=alert(1)>" not in out["indicesHtml"]
    assert "&lt;img src=x onerror=alert(1)&gt;" in out["indicesHtml"]
    assert "<script>bad()</script>" not in out["valHtml"]
    assert "&lt;script&gt;bad()&lt;/script&gt;" in out["valHtml"]
    # Core metrics & sparkline & valuation badge rendered
    assert "3,355.25" in out["indicesHtml"]
    assert "<polyline" in out["indicesHtml"]
    assert out["totalAmount"] == "1.65万亿"
    assert out["limitUp"] == "88"
    assert "2100" in out["distHtml"]
    assert "低估" in out["valHtml"]
    assert "000001.SH" in out["sidebarHtml"]
    assert out["isIdxSh"] is True
    assert out["isIdxSzStock"] is False
    assert out["isIdxBj"] is True


def test_market_workspace_ignores_stale_responses_and_syncs_index_sidebar_tab():
    """A late response for an old range must not overwrite the newest one, and opening an index
    from the dashboard must switch the sidebar list state to the index tab."""
    out = _run_ui_case("market_request_guards")
    assert out["tabs"] == {"sidebarTab": "index", "sidebarStateTab": "index"}
    assert out["afterLatest"] == "1y"
    assert out["afterStale"] == "1y"


def test_kline_zero_axis_and_signed_pct_scale_present():
    """K-line and intraday charts render left-side signed +/-% scale, 0% zero axis, and toggle button."""
    html = INDEX_HTML.read_text(encoding="utf-8")
    assert 'id="btn-toggle-pct-axis"' in html
    assert "onclick=\"togglePctAxis()\"" in html
    assert "leftPriceScale:" in html
    assert "title: '0%'" in html
    assert "function updateKlinePctAxis()" in html
    assert "function updateIntradayPctAxis(" in html
    assert "function togglePctAxis()" in html


def test_pct_axis_keeps_both_price_scales_aligned():
    """±% left axis stays pixel-aligned with the right price scale.

    Bounds must cover every visible right-axis overlay (BOLL, MA), the percentage series is only
    rebuilt when its base changes, the intraday ±% toggle must not refit the view, and switching
    K-line / intraday clears the percentage series before new points are written.
    """
    out = _run_ui_case("pct_axis_scale_sync")
    assert out["panSameBase"]["rebuilt"] is False
    assert out["panNewBase"] == {"base": 12, "rebuilt": True}
    assert out["boll"]["on"]["minPrice"] == 5 and out["boll"]["on"]["maxPrice"] == 15
    assert out["boll"]["off"] == out["boll"]["before"]
    assert out["ma"]["visible"]["maxPrice"] == 14
    assert out["ma"]["hidden"]["maxPrice"] == 10.5
    for key, visible in (("intradayToggleOff", False), ("intradayToggleOn", True)):
        assert out[key]["priceRedrawn"] is False
        assert out[key]["fitContent"] == 0
        assert out[key]["leftAxisVisible"] is visible
        assert out[key]["pctVisible"] is visible
    assert out["modeSwitch"]["kline"][0] == "clear"
    assert out["modeSwitch"]["intraday"][0] == "clear"


def test_sync_trigger_omits_periods_for_market_overview():
    """market_overview 不带 periods，让服务端默认周期（日线 / 周线 / 月线）生效。"""
    out = _run_ui_case("sync_trigger_periods")
    overview, index_kline = out

    assert "periods" not in overview
    assert overview["action"] == "market_overview"

    # K 线类任务行为不变：勾选了周期才发送，未勾选时由前端拦截、不发请求。
    assert index_kline["periods"] == ["1d", "1w"]
    assert len(out) == 2


def test_market_breadth_and_distribution_linkage():
    """市场宽度与涨跌分布支持趋势图悬停预览、点击锁定、日期步进以及分布区间双向联动。"""
    try:
        html = INDEX_HTML.read_text(encoding="utf-8")
    except OSError as exc:
        pytest.fail(f"无法读取前端页面 {INDEX_HTML}: {exc}")
    assert 'id="btn-breadth-prev"' in html
    assert 'id="btn-breadth-next"' in html
    assert 'id="btn-breadth-reset"' in html
    assert 'id="mb-dist-readout"' in html
    assert 'data-bmetric="above_ma60_ratio"' in html

    out = _run_ui_case("market_breadth_linkage")
    assert out["hasCrosshairSub"] is True
    assert out["hasClickSub"] is True

    # Initial renders latest day (2026-12-25)
    assert "2026-12-25" in out["initial"]["date"]
    assert out["initial"]["up"] == "3,800"
    assert out["initial"]["limitUp"] == "92"
    assert out["initial"]["totalAmount"] == "1.65万亿"
    assert "2400" in out["initial"]["distHtml"]
    assert out["initial"]["resetHidden"] is True
    assert out["initial"]["nextDisabled"] is True
    assert out["initial"]["prevDisabled"] is False

    # Hovering historical bar previews that day's breadth, turnover & distribution
    assert "2026-12-24" in out["hoveredDay1"]["date"]
    assert "预览" in out["hoveredDay1"]["date"]
    assert out["hoveredDay1"]["up"] == "1,200"
    assert out["hoveredDay1"]["limitUp"] == "28"
    assert out["hoveredDay1"]["totalAmount"] == "1.12万亿"
    assert "2100" in out["hoveredDay1"]["distHtml"]

    # Leaving chart reverts to latest day
    assert "2026-12-25" in out["afterLeave"]["date"]
    assert out["afterLeave"]["up"] == "3,800"

    # Clicking pins historical day and shows reset button + marker + highlighted bar
    assert "2026-12-24" in out["pinnedDay1"]["date"]
    assert "锁定" in out["pinnedDay1"]["date"]
    assert out["pinnedDay1"]["resetHidden"] is False
    assert out["pinnedDay1"]["prevDisabled"] is True
    assert out["pinnedDay1"]["nextDisabled"] is False
    assert len(out["markersWhenPinned"]) == 1
    assert out["markersWhenPinned"][0]["time"] == "2026-12-24"
    pinned_colors = {x["time"]: x["color"] for x in out["amtColorsWhenPinned"]}
    assert "0.85" in pinned_colors["2026-12-24"]
    assert "0.22" in pinned_colors["2026-12-25"]

    # Hovering another bar while pinned previews it, and leaving restores the pinned date
    assert "2026-12-25" in out["previewDay2WhilePinned"]["date"]
    assert "2026-12-24" in out["afterLeaveWhilePinned"]["date"]
    assert "锁定" in out["afterLeaveWhilePinned"]["date"]

    # Bidirectional breadth group <-> distribution bucket readout
    assert "大跌(<-5%)" in out["readoutHoverGroup"]
    assert "320" in out["readoutHoverGroup"]
    assert "<-9%" in out["readoutPinnedBucket"]
    assert "45" in out["readoutPinnedBucket"]
    assert "锁定" in out["readoutAfterClearHover"]

    # Stepper & reset controls work
    assert "2026-12-25" in out["afterStepForward"]["date"]
    assert out["afterStepForward"]["resetHidden"] is True
    assert "2026-12-24" in out["afterStepBack"]["date"]
    assert out["afterStepBack"]["resetHidden"] is False
    assert "2026-12-25" in out["afterReset"]["date"]
    assert out["markersAfterReset"] == []

    # Switching trend metric to above_ma60_ratio updates line series values
    assert out["lineAfterMa60"] == [
        {"time": "2026-12-24", "value": 44.2},
        {"time": "2026-12-25", "value": 56.8},
    ]

    # Fallback path with empty breadthSeries still renders overview.breadth_series
    assert out["lineAfterFallback"] == [
        {"time": "2026-12-24", "value": 24.0},
        {"time": "2026-12-25", "value": 76.0},
    ]


def test_shortline_ladder_jump_displays_correct_stock_name():
    """从连板天梯/题材龙头跳转到个股明细时，正确展示目标股票名称且不与先前标的竞态。"""
    out = _run_ui_case("shortline_jump_stock_name")

    # Buttons pass symbol and name via escaped data-* attributes (never raw unescaped HTML)
    assert 'data-sym="002101.SZ"' in out["ladderHtml"]
    assert 'data-name="广东鸿图"' in out["ladderHtml"]
    assert 'data-sym="002101.SZ"' in out["themeHtml"]
    assert 'data-name="广东鸿图"' in out["themeHtml"]
    assert "<img src=x>" not in out["ladderHtml"]
    assert "&lt;img src=x&gt;" in out["ladderHtml"]

    # Jumping from ladder immediately switches to stock tab and displays the target stock name
    jump = out["afterLadderJump"]
    assert jump["page"] == "kline"
    assert jump["sidebarTab"] == "stock"
    assert jump["sidebarStateTab"] == "stock"
    assert jump["currentSymbol"] == "002101.SZ"
    assert jump["quoteName"] == "广东鸿图"
    assert jump["quoteSymbol"] == "002101.SZ"
    assert jump["mobileName"] == "广东鸿图"
    assert jump["mobileCode"] == "002101.SZ"

    # Must not fire a stale /api/kline request for the previously active stock (600519.SH)
    kline_urls = [u for u in out["fetchedUrls"] if u.startswith("/api/kline")]
    assert not any("600519.SH" in u for u in kline_urls)
    assert any("002101.SZ" in u for u in kline_urls)

    # Jumping without an explicit name falls back to /api/stocks lookup and resolves the real name
    nameless = out["afterNamelessJump"]
    assert nameless["currentSymbol"] == "300750.SZ"
    assert nameless["quoteName"] == "宁德时代"
    assert nameless["mobileName"] == "宁德时代"
    assert nameless["industry"] == "电池"


def test_breadth_click_jumps_to_kline_with_pct_filter():
    """Clicking breadth groups or distribution buckets jumps to K-line page with pct_filter."""
    html = INDEX_HTML.read_text(encoding="utf-8")
    assert 'id="stock-pct-filter-bar"' in html
    assert "function jumpToKlineByPctFilter(" in html
    assert "function clearStockPctFilter(" in html
    assert "params.set('pct_filter', pctFilter)" in html
    assert "jumpToKlineByPctFilter(group);" in html
    assert "jumpToKlineByPctFilter(bucket);" in html


def test_clear_pct_filter_hides_and_resets_chart_empty_state():
    out = _run_ui_case("pct_filter_empty_clear")
    assert out["hidden"] is True
    assert out["title"] == ""
    assert out["desc"] == ""
    assert len(out["fetchedUrls"]) == 1
    assert "pct_filter=" not in out["fetchedUrls"][0]

