
"use strict";

/* ==================================================
   CryptoStream - Dashboard Application
   ================================================== */

const API_BASE = "/api";
const REFRESH_INTERVAL = 30000;
const FRESHNESS_SECONDS = 180;
const MAX_EVENTS = 30;

const COINS = {
    BTC: { name: "Bitcoin", icon: "₿" },
    ETH: { name: "Ethereum", icon: "Ξ" },
    SOL: { name: "Solana", icon: "S" },
    BNB: { name: "BNB", icon: "B" },
    XRP: { name: "XRP", icon: "X" }
};

const state = {
    prices: [],
    history: [],
    events: [],
    eventCount: 0,
    socket: null,
    reconnectDelay: 1000,
    reconnectTimer: null,
    refreshing: false,
    refreshPending: false,
    historyRequest: 0,
    historySource: "",
    historySymbol: "",
    stopped: false
};

const $ = (id) => document.getElementById(id);

/* ==================================================
   Utility Functions
   ================================================== */

function escapeHTML(value) {
    return String(value ?? "").replace(
        /[&<>"']/g,
        (character) => ({
            "&": "&amp;",
            "<": "&lt;",
            ">": "&gt;",
            '"': "&quot;",
            "'": "&#39;"
        })[character]
    );
}

function formatNumber(value, digits = 2) {
    if (
        value === null ||
        value === undefined ||
        !Number.isFinite(Number(value))
    ) {
        return "—";
    }

    return Number(value).toLocaleString("en-US", {
        minimumFractionDigits: digits,
        maximumFractionDigits: digits
    });
}

function formatPrice(value) {
    const number = Number(value);

    return formatNumber(
        value,
        Math.abs(number) < 1 ? 6 : 2
    );
}

function formatTime(value) {
    if (!value) return "—";

    const date = new Date(value);

    if (Number.isNaN(date.getTime())) {
        return "—";
    }

    return date.toLocaleString();
}

function formatChange(value) {
    if (
        value === null ||
        value === undefined ||
        !Number.isFinite(Number(value))
    ) {
        return "—";
    }

    const number = Number(value);
    const prefix = number > 0 ? "+" : "";

    return `${prefix}${formatNumber(number, 2)}%`;
}

function changeClass(value) {
    if (value === null || value === undefined) {
        return "neutral";
    }

    if (Number(value) > 0) return "positive";
    if (Number(value) < 0) return "negative";

    return "neutral";
}

function badge(value) {
    const label = String(value ?? "UNAVAILABLE");

    const className = label
        .toLowerCase()
        .replace(/[^a-z0-9_]/g, "_");

    return `
        <span class="badge ${className}">
            ${escapeHTML(label)}
        </span>
    `;
}

function showError(message) {
    $("error-banner").textContent = message;
    $("error-banner").hidden = false;
}

function clearError() {
    $("error-banner").hidden = true;
}

/* ==================================================
   REST API Communication
   ================================================== */

async function fetchJSON(path) {
    const controller = new AbortController();

    const timeout = setTimeout(
        () => controller.abort(),
        12000
    );

    try {
        const response = await fetch(
            `${API_BASE}${path}`,
            {
                signal: controller.signal,
                cache: "no-store",
                headers: {
                    Accept: "application/json"
                }
            }
        );

        if (!response.ok) {
            throw new Error(
                `${path}: HTTP ${response.status}`
            );
        }

        return await response.json();

    } finally {
        clearTimeout(timeout);
    }
}

/* ==================================================
   Market Prices
   ================================================== */

function getFreshness(record) {
    if (record.source === "CSV") {
        return "HISTORICAL";
    }

    const timestamp = new Date(
        record.source_timestamp
    ).getTime();

    if (!Number.isFinite(timestamp)) {
        return "UNAVAILABLE";
    }

    const age = (Date.now() - timestamp) / 1000;

    if (age > FRESHNESS_SECONDS || age < -5) {
        return "STALE";
    }

    return "FRESH";
}

function renderMarket() {
    const source = $("source-select").value;

    const selected = state.prices.filter(
        (record) => record.source === source
    );

    $("asset-count").textContent = Object.keys(COINS).length;

    $("market-grid").innerHTML = Object.entries(COINS)
        .map(([symbol, coin]) => {

            const record = selected.find(
                (item) => item.symbol === symbol
            );

            if (!record) {
                return `
                    <article class="coin-card">
                        <div class="coin-header">
                            <div class="coin-icon ${symbol.toLowerCase()}">
                                ${coin.icon}
                            </div>
                            <div>
                                <p class="coin-name">${coin.name}</p>
                                <p class="coin-symbol">${symbol}</p>
                            </div>
                        </div>

                        <p class="empty-state">
                            No data available
                        </p>
                    </article>
                `;
            }

            return `
                <article class="coin-card">

                    <div class="coin-header">
                        <div class="coin-icon ${symbol.toLowerCase()}">
                            ${coin.icon}
                        </div>

                        <div>
                            <p class="coin-name">${coin.name}</p>
                            <p class="coin-symbol">${symbol}</p>
                        </div>
                    </div>

                    <div class="coin-price">
                        ${formatPrice(record.price)}
                    </div>

                    <div class="coin-currency">
                        ${escapeHTML(record.currency)}
                        · ${escapeHTML(record.source)}
                    </div>

                    <div class="coin-pkr">
                        PKR ≈ ${formatNumber(record.price_pkr_estimate)}
                    </div>

                    <div class="coin-change ${changeClass(record.change_24h_pct)}">
                        ${formatChange(record.change_24h_pct)} · 24h
                    </div>

                    <div class="coin-footer">
                        ${badge(record.alert)}
                        ${badge(getFreshness(record))}
                    </div>

                    <div class="coin-timestamp">
                        Source time:
                        ${escapeHTML(formatTime(record.source_timestamp))}
                    </div>

                </article>
            `;

        }).join("");
}

async function loadMarket() {
    const result = await fetchJSON("/prices/latest");

    state.prices = result.data;

    renderMarket();

    $("last-updated").textContent =
        `Retrieved: ${new Date().toLocaleTimeString()}`;
}

/* ==================================================
   Historical Price Chart
   ================================================== */

async function loadHistory() {
    const request = ++state.historyRequest;

    const symbol = $("chart-symbol").value;
    const source = $("source-select").value;

    try {
        const result = await fetchJSON(
            `/prices/history/${encodeURIComponent(symbol)}?limit=1000`
        );

        if (request !== state.historyRequest) {
            return;
        }

        const records = result.data.filter(
            (record) =>
                record.source === source &&
                record.price !== null &&
                Number.isFinite(Number(record.price)) &&
                Number.isFinite(
                    new Date(record.recorded_at).getTime()
                )
        );

        // Keep a single currency per chart.
        const currency = records[0]?.currency;

        state.history = records
            .filter((record) => record.currency === currency)
            .sort(
                (a, b) =>
                    new Date(a.recorded_at) -
                    new Date(b.recorded_at)
            )
            .slice(-60);

        state.historySource = source;
        state.historySymbol = symbol;

        drawChart();

    } catch (error) {
        if (request !== state.historyRequest) {
            return;
        }

        state.history = [];
        state.historySource = source;
        state.historySymbol = symbol;

        drawChart();

        $("chart-summary").textContent =
            "Historical data unavailable";

        throw error;
    }
}

function drawChart() {
    const canvas = $("price-chart");
    const context = canvas.getContext("2d");

    const width = canvas.clientWidth;
    const height = canvas.clientHeight;

    if (!width || !height) return;

    const ratio = window.devicePixelRatio || 1;

    canvas.width = Math.round(width * ratio);
    canvas.height = Math.round(height * ratio);

    context.setTransform(ratio, 0, 0, ratio, 0, 0);
    context.clearRect(0, 0, width, height);

    const records = state.history;

    if (!records.length) {
        context.fillStyle = "#94a3b8";
        context.font = "13px Segoe UI";
        context.textAlign = "center";

        context.fillText(
            "No historical observations available",
            width / 2,
            height / 2
        );

        $("chart-summary").textContent =
            "No historical data";

        $("chart-caption").textContent =
            `${state.historySymbol} · ${state.historySource}`;

        return;
    }

    const values = records.map(
        (record) => Number(record.price)
    );

    const timestamps = records.map(
        (record) => new Date(record.recorded_at).getTime()
    );

    const latest = records[records.length - 1];

    $("chart-summary").textContent =
        `${state.historySymbol} · ${formatPrice(latest.price)} ${latest.currency}`;

    $("chart-caption").textContent =
        `${state.historySource} · ${records.length} observations · Recorded time (local)`;

    const padding = {
        left: 78,
        right: 15,
        top: 15,
        bottom: 34
    };

    const plotWidth = Math.max(
        1,
        width - padding.left - padding.right
    );

    const plotHeight = Math.max(
        1,
        height - padding.top - padding.bottom
    );

    let minimum = Math.min(...values);
    let maximum = Math.max(...values);

    const margin =
        (maximum - minimum) * 0.1 ||
        Math.abs(maximum) * 0.001 ||
        0.0001;

    minimum -= margin;
    maximum += margin;

    const firstTime = timestamps[0];
    const lastTime = timestamps[timestamps.length - 1];
    const timeRange = lastTime - firstTime;

    const x = (index) => padding.left + (
        timeRange > 0
            ? (timestamps[index] - firstTime) / timeRange
            : 0.5
    ) * plotWidth;

    const y = (value) =>
        padding.top +
        (maximum - value) /
        (maximum - minimum) * plotHeight;

    // Horizontal grid and price labels.

    context.font = "10px Segoe UI";

    for (let index = 0; index <= 4; index++) {
        const position =
            padding.top + index / 4 * plotHeight;

        const price =
            maximum - index / 4 * (maximum - minimum);

        context.beginPath();
        context.strokeStyle = "#233047";

        context.moveTo(padding.left, position);
        context.lineTo(width - padding.right, position);
        context.stroke();

        context.fillStyle = "#94a3b8";
        context.textAlign = "right";

        context.fillText(
            formatPrice(price),
            padding.left - 8,
            position + 3
        );
    }

    // Draw the price line.

    context.beginPath();

    values.forEach((value, index) => {
        if (index === 0) {
            context.moveTo(x(index), y(value));
        } else {
            context.lineTo(x(index), y(value));
        }
    });

    context.strokeStyle = "#2dd4bf";
    context.lineWidth = 2;
    context.stroke();

    // Highlight the latest observation.

    context.beginPath();

    context.arc(
        x(values.length - 1),
        y(values[values.length - 1]),
        4,
        0,
        Math.PI * 2
    );

    context.fillStyle = "#2dd4bf";
    context.fill();

    // Display time labels.

    const labelCount = Math.min(4, records.length);

    for (let index = 0; index < labelCount; index++) {
        const recordIndex = labelCount === 1
            ? 0
            : Math.round(
                index * (records.length - 1) /
                (labelCount - 1)
            );

        const label = new Date(
            records[recordIndex].recorded_at
        ).toLocaleTimeString([], {
            hour: "2-digit",
            minute: "2-digit"
        });

        context.fillStyle = "#94a3b8";

        context.textAlign =
            index === 0 ? "left" :
            index === labelCount - 1 ? "right" :
            "center";

        context.fillText(
            label,
            x(recordIndex),
            height - 10
        );
    }
}

/* ==================================================
   Exchange Comparisons
   ================================================== */

async function loadComparisons() {
    const result = await fetchJSON("/comparisons");

    $("comparison-body").innerHTML = result.data
        .map((record) => {

            const prices = record.exchange_prices || {};

            const lowest =
                record.lowest_exchange === "TIE"
                    ? "Tie"
                    : record.lowest_exchange || "—";

            return `
                <tr>
                    <td><strong>${escapeHTML(record.symbol)}</strong></td>

                    <td>
                        ${formatPrice(prices.Binance)}
                    </td>

                    <td>
                        ${formatPrice(prices.Bybit)}
                    </td>

                    <td>
                        ${escapeHTML(lowest)}
                    </td>

                    <td>
                        ${formatPrice(record.price_difference)}
                        ${record.price_difference == null
                            ? ""
                            : escapeHTML(record.currency || "")}
                    </td>

                    <td>
                        ${record.percentage_difference == null
                            ? "—"
                            : `${formatNumber(record.percentage_difference, 4)}%`}
                    </td>

                    <td>${badge(record.status)}</td>
                </tr>
            `;

        }).join("") || `
            <tr>
                <td colspan="7">No comparisons available</td>
            </tr>
        `;
}

/* ==================================================
   Recent Processing Batches
   ================================================== */

async function loadBatches() {
    const result = await fetchJSON("/batches?limit=10");

    const batches = result.data;
    const latest = batches[0];

    if (latest) {
        $("batch-metric").textContent =
            `${latest.valid_records ?? "—"}/${latest.total_records ?? "—"}`;

        $("batch-description").textContent =
            `${latest.status} · ${latest.rejected_records ?? "—"} rejected`;

    } else {
        $("batch-metric").textContent = "—";
        $("batch-description").textContent = "No batches";
    }

    $("batch-body").innerHTML = batches.map(
        (batch) => `
            <tr>
                <td class="batch-id"
                    title="${escapeHTML(batch.batch_id)}">

                    ${escapeHTML(batch.batch_id.slice(0, 8))}...

                </td>

                <td>${escapeHTML(batch.batch_type)}</td>
                <td>${badge(batch.status)}</td>
                <td>${escapeHTML(batch.total_records ?? "—")}</td>
                <td>${escapeHTML(batch.valid_records ?? "—")}</td>
                <td>${escapeHTML(batch.rejected_records ?? "—")}</td>
                <td>${escapeHTML(batch.attempt_count ?? "—")}</td>

                <td>
                    ${escapeHTML(
                        formatTime(batch.processing_completed_at)
                    )}
                </td>
            </tr>
        `
    ).join("") || `
        <tr>
            <td colspan="8">No processing batches available</td>
        </tr>
    `;
}

/* ==================================================
   System Health Monitoring
   ================================================== */

function setHealth(id, text, healthy) {
    const element = $(id);

    element.textContent = text;
    element.className =
        healthy ? "healthy" : "unhealthy";
}

async function checkHealth() {
    const results = await Promise.allSettled([
        fetchJSON("/health"),
        fetchJSON("/health/db"),
        fetchJSON("/health/streaming")
    ]);

    const apiHealthy =
        results[0].status === "fulfilled" &&
        results[0].value.status === "healthy";

    const dbHealthy =
        results[1].status === "fulfilled" &&
        results[1].value.status === "healthy";

    const streamingHealthy =
        results[2].status === "fulfilled" &&
        results[2].value.redis_connected === true;

    setHealth(
        "api-health",
        apiHealthy ? "Healthy" : "Unavailable",
        apiHealthy
    );

    setHealth(
        "db-health",
        dbHealthy ? "Healthy" : "Unavailable",
        dbHealthy
    );

    setHealth(
        "redis-health",
        streamingHealthy ? "Connected" : "Unavailable",
        streamingHealthy
    );

    $("client-count").textContent = streamingHealthy
        ? results[2].value.websocket_clients
        : "—";
}

/* ==================================================
   Live Event Rendering
   ================================================== */

function renderEvents() {
    $("event-count").textContent =
        `${state.eventCount} events`;

    $("event-list").innerHTML = state.events
        .map((event) => `
            <article class="event-item">

                <div class="event-title">
                    Batch Completed
                </div>

                <div class="event-time">
                    ${escapeHTML(formatTime(event.published_at))}
                </div>

                <div class="event-id">
                    ${escapeHTML(event.batch_id)}
                </div>

                <div class="event-stats">
                    <span class="positive">
                        Valid: ${escapeHTML(event.valid_records)}
                    </span>

                    <span class="${event.rejected_records > 0 ? "negative" : "neutral"}">
                        Rejected: ${escapeHTML(event.rejected_records)}
                    </span>

                    <span>
                        Inserted: ${escapeHTML(event.inserted_records)}
                    </span>
                </div>

            </article>
        `).join("") || `
            <p class="empty-state">
                Waiting for live batch notifications...
            </p>
        `;
}

/* ==================================================
   WebSocket Connection and Automatic Reconnection
   ================================================== */

function setConnection(status, message) {
    $("connection-dot").className =
        `status-dot ${status}`;

    $("connection-text").textContent = message;
}

function scheduleReconnect() {
    if (state.stopped || state.reconnectTimer) {
        return;
    }

    const delay = state.reconnectDelay;

    setConnection(
        "disconnected",
        `Reconnecting in ${delay / 1000}s`
    );

    state.reconnectTimer = setTimeout(() => {
        state.reconnectTimer = null;
        connectWebSocket();
    }, delay);

    state.reconnectDelay = Math.min(
        delay * 2,
        30000
    );
}

function connectWebSocket() {
    if (state.stopped) return;

    if (
        state.socket &&
        (
            state.socket.readyState === WebSocket.OPEN ||
            state.socket.readyState === WebSocket.CONNECTING
        )
    ) {
        return;
    }

    const protocol =
        window.location.protocol === "https:"
            ? "wss:"
            : "ws:";

    const url =
        `${protocol}//${window.location.host}/ws/live`;

    setConnection("connecting", "Connecting...");

    const socket = new WebSocket(url);

    state.socket = socket;

    socket.onopen = () => {
        state.reconnectDelay = 1000;

        setConnection(
            "connected",
            "WebSocket connected"
        );

        refreshDashboard();
    };

    socket.onmessage = (message) => {
        try {
            const event = JSON.parse(message.data);

            if (event.schema_version !== 1) {
                return;
            }

            if (event.event_type === "connection.established") {
                return;
            }

            if (
                event.event_type === "batch.completed" &&
                typeof event.batch_id === "string" &&
                Number.isInteger(event.valid_records) &&
                Number.isInteger(event.rejected_records) &&
                Number.isInteger(event.inserted_records)
            ) {
                const duplicate = state.events.some(
                    (item) => item.batch_id === event.batch_id
                );

                if (duplicate) return;

                state.events.unshift(event);

                state.events = state.events.slice(
                    0,
                    MAX_EVENTS
                );

                state.eventCount++;

                renderEvents();
                refreshDashboard();
            }

        } catch (error) {
            console.warn("Invalid live event:", error);
        }
    };

    socket.onerror = () => {
        socket.close();
    };

    socket.onclose = () => {
        state.socket = null;

        if (!state.stopped) {
            scheduleReconnect();
        }
    };
}

/* ==================================================
   Dashboard Refresh Coordinator
   ================================================== */

async function refreshDashboard() {
    if (state.refreshing) {
        state.refreshPending = true;
        return;
    }

    state.refreshing = true;

    $("refresh-button").disabled = true;
    $("refresh-button").textContent = "Refreshing...";

    try {
        const results = await Promise.allSettled([
            loadMarket(),
            loadHistory(),
            loadComparisons(),
            loadBatches(),
            checkHealth()
        ]);

        const failures = results.filter(
            (result) => result.status === "rejected"
        );

        if (failures.length) {
            showError(
                "Some dashboard data could not be refreshed. " +
                "Previously displayed values may be outdated."
            );

            failures.forEach(
                (failure) => console.warn(failure.reason)
            );

            renderMarket();

        } else {
            clearError();
        }

    } finally {
        state.refreshing = false;

        $("refresh-button").disabled = false;
        $("refresh-button").textContent = "Refresh Data";

        if (state.refreshPending) {
            state.refreshPending = false;
            refreshDashboard();
        }
    }
}

/* ==================================================
   Application Initialization
   ================================================== */

function initializeDashboard() {
    $("source-select").addEventListener(
        "change",
        () => {
            renderMarket();

            loadHistory().catch((error) => {
                showError("Unable to load selected history.");
                console.warn(error);
            });
        }
    );

    $("chart-symbol").addEventListener(
        "change",
        () => {
            loadHistory().catch((error) => {
                showError("Unable to load selected history.");
                console.warn(error);
            });
        }
    );

    $("refresh-button").addEventListener(
        "click",
        refreshDashboard
    );

    const observer = new ResizeObserver(drawChart);

    observer.observe(
        document.querySelector(".chart-container")
    );

    refreshDashboard();
    connectWebSocket();

    const refreshTimer = setInterval(
        refreshDashboard,
        REFRESH_INTERVAL
    );

    window.addEventListener("beforeunload", () => {
        state.stopped = true;

        clearInterval(refreshTimer);
        clearTimeout(state.reconnectTimer);

        observer.disconnect();

        if (state.socket) {
            state.socket.close();
        }
    });
}

document.addEventListener(
    "DOMContentLoaded",
    initializeDashboard
);
