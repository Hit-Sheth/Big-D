/**
 * Delhi Urban Intelligence — App Logic
 * Handles tab navigation, data loading, and populating UI elements.
 */

document.addEventListener('DOMContentLoaded', () => {
    console.log("Initializing Delhi Urban Intelligence Dashboard...");

    // Check if data is loaded
    if (typeof window.DASHBOARD_DATA === 'undefined') {
        document.getElementById('main-content').innerHTML = `
            <div style="text-align:center; padding: 4rem; color: #ef4444;">
                <h2>⚠️ Data Not Found</h2>
                <p>Please run the PySpark pipeline first to generate processed_data/dashboard_data.js</p>
                <code style="display:block; margin-top:1rem; padding:1rem; background:rgba(0,0,0,0.5); border-radius:0.5rem;">
                    python spark_pipeline/main_pipeline.py
                </code>
            </div>
        `;
        return;
    }

    const data = window.DASHBOARD_DATA;
    console.log("Dashboard Data Loaded:", data);

    // Make charts data globally accessible
    window.appData = data;

    // 1. Setup Tab Navigation
    setupTabs();

    // 2. Populate Header & Footer meta
    populateMeta(data);

    // 3. Populate KPIs
    populateKPIs(data.kpi);

    // 4. Populate Tables and Custom UI
    populateWorstDaysTable(data.worst_days);
    populateCorrelationMatrix(data.correlation_results);
    populateDataQuality(data.data_quality);
    populatePipelineDiagram();
    populateBDAConcepts();

    // 5. Initialize Charts (Defined in charts.js)
    if (typeof window.initAllCharts === 'function') {
        window.initAllCharts(data);
    }
});

function setupTabs() {
    const tabBtns = document.querySelectorAll('.tab-btn');
    const tabPanels = document.querySelectorAll('.tab-panel');

    tabBtns.forEach(btn => {
        btn.addEventListener('click', () => {
            // Remove active class from all
            tabBtns.forEach(b => b.classList.remove('active'));
            tabPanels.forEach(p => p.classList.remove('active'));

            // Add active class to clicked
            btn.classList.add('active');
            const targetId = `panel-${btn.dataset.tab}`;
            document.getElementById(targetId).classList.add('active');
            
            // Trigger chart resize for the newly visible panel
            window.dispatchEvent(new Event('resize'));
        });
    });
}

function populateMeta(data) {
    const badge = document.getElementById('badge-records');
    const total = (data.kpi.total_records_processed / 1000).toFixed(1);
    badge.innerHTML = `📊 ${total}k Records Processed`;

    const footer = document.getElementById('footer-meta');
    footer.innerHTML = `Generated at: ${new Date(data.generated_at).toLocaleString()} | Spark Version: ${data.spark_version}`;
}

function populateKPIs(kpi) {
    const kpiGrid = document.getElementById('kpi-cards');
    
    // Determine AQI color
    let aqiColorClass = 'good';
    if (kpi.avg_pm25 > 60) aqiColorClass = 'moderate';
    if (kpi.avg_pm25 > 120) aqiColorClass = 'poor';

    const cardsHtml = `
        <div class="kpi-card">
            <div class="kpi-title">Average PM2.5 (10y) <span>🌬️</span></div>
            <div class="kpi-value ${aqiColorClass}">${kpi.avg_pm25.toFixed(1)} <span style="font-size:0.5em;color:var(--text-secondary)">µg/m³</span></div>
        </div>
        <div class="kpi-card">
            <div class="kpi-title">Worst Pollution Day <span>💀</span></div>
            <div class="kpi-value poor">${kpi.max_pm25.toFixed(0)} <span style="font-size:0.5em;color:var(--text-secondary)">µg/m³</span></div>
            <div style="font-size:0.75rem; color:var(--text-muted); margin-top:0.25rem">${kpi.worst_day}</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-title">Average Temp <span>🌡️</span></div>
            <div class="kpi-value">${kpi.avg_temp.toFixed(1)}°C</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-title">Most Congested Road <span>🚗</span></div>
            <div class="kpi-value" style="font-size: 1.25rem; margin-top:0.5rem; line-height:1.2;">
                ${kpi.most_congested_road}
            </div>
            <div style="font-size:0.75rem; color:var(--accent-orange); margin-top:0.5rem">
                Delay Factor: ${kpi.most_congested_ratio}x
            </div>
        </div>
    `;
    
    kpiGrid.innerHTML = cardsHtml;
}

function populateWorstDaysTable(worstDays) {
    const container = document.getElementById('worst-days-table');
    
    let tableHtml = `
        <table>
            <thead>
                <tr>
                    <th>Date</th>
                    <th>Season</th>
                    <th>PM2.5</th>
                    <th>PM10</th>
                    <th>O3</th>
                    <th>NO2</th>
                </tr>
            </thead>
            <tbody>
    `;

    worstDays.slice(0, 15).forEach(day => {
        const pmClass = day.pm25 > 250 ? 'severe' : 'vpoor';
        tableHtml += `
            <tr>
                <td>${day.date}</td>
                <td>${day.season}</td>
                <td><span class="tag ${pmClass}">${day.pm25}</span></td>
                <td>${day.pm10}</td>
                <td>${day.o3}</td>
                <td>${day.no2}</td>
            </tr>
        `;
    });

    tableHtml += `</tbody></table>`;
    container.innerHTML = tableHtml;
}

function populateCorrelationMatrix(correlations) {
    const container = document.getElementById('correlation-matrix');
    
    let html = '<div class="corr-grid">';
    
    correlations.forEach(c => {
        let valClass = '';
        if (c.correlation > 0.4) valClass = 'corr-strong-pos';
        else if (c.correlation > 0) valClass = 'corr-moderate-pos';
        else if (c.correlation < -0.4) valClass = 'corr-strong-neg';
        else valClass = 'corr-moderate-neg';

        let emoji = '🔗';
        if (c.label.includes('Temperature')) emoji = '🌡️';
        if (c.label.includes('Humidity')) emoji = '💧';
        if (c.label.includes('Wind')) emoji = '💨';
        if (c.label.includes('Visibility')) emoji = '👁️';

        html += `
            <div class="corr-item">
                <div class="corr-label">${emoji} ${c.label}</div>
                <div class="corr-value ${valClass}">${c.correlation.toFixed(3)}</div>
            </div>
        `;
    });
    
    html += '</div>';
    html += `<p style="margin-top:1rem; font-size:0.85rem; color:var(--text-muted)">
        * Calculated using PySpark's Pearson Correlation over joined 10-year daily historical data.
    </p>`;
    
    container.innerHTML = html;
}

function populateDataQuality(dq) {
    const container = document.getElementById('data-quality-report');
    
    const html = `
        <div class="dq-grid">
            <div class="dq-section">
                <h4>🌬️ Air Quality Data</h4>
                <div class="dq-item"><span>Total Raw Rows:</span> <span>${dq.aqi.total_records.toLocaleString()}</span></div>
                <div class="dq-item"><span>Clean Rows:</span> <span style="color:#34d399">${dq.aqi.clean_records.toLocaleString()}</span></div>
                <div class="dq-item"><span>Date Range:</span> <span>${dq.aqi.date_range.start} to ${dq.aqi.date_range.end}</span></div>
                <h5 style="margin-top:0.5rem; color:var(--text-secondary)">Missing Values:</h5>
                <div class="dq-item" style="color:var(--text-muted)"><span>PM2.5:</span> <span>${dq.aqi.missing_values.pm25} nulls</span></div>
            </div>
            <div class="dq-section">
                <h4>🌡️ Weather Data</h4>
                <div class="dq-item"><span>Hourly Raw Rows:</span> <span>${dq.weather.total_records.toLocaleString()}</span></div>
                <div class="dq-item"><span>Aggregated Daily:</span> <span style="color:#34d399">${dq.weather.daily_aggregated.toLocaleString()}</span></div>
            </div>
            <div class="dq-section">
                <h4>🚗 Traffic Data</h4>
                <div class="dq-item"><span>Total Source Segments:</span> <span>${dq.traffic.total_segments.toLocaleString()}</span></div>
                <div class="dq-item"><span>Valid Streets Joined:</span> <span style="color:#34d399">${dq.traffic.unique_streets.toLocaleString()}</span></div>
            </div>
        </div>
    `;
    
    container.innerHTML = html;
}

function populatePipelineDiagram() {
    const container = document.getElementById('pipeline-diagram');
    container.innerHTML = `
        <div class="pipe-node">
            <h4>1. Extract</h4>
            <p>CSV + JSON Files<br>130K+ Records</p>
        </div>
        <div class="pipe-arrow">➜</div>
        <div class="pipe-node">
            <h4>2. PySpark DataFrames</h4>
            <p>Schema Inference<br>Data Type Casting</p>
        </div>
        <div class="pipe-arrow">➜</div>
        <div class="pipe-node" style="border-color:var(--accent-purple)">
            <h4>3. Transform & Aggregate</h4>
            <p>Hourly → Daily Averages<br>Date Parsing, Null Handling</p>
        </div>
        <div class="pipe-arrow">➜</div>
        <div class="pipe-node" style="border-color:var(--accent-teal)">
            <h4>4. Data Fusion (JOIN)</h4>
            <p>Air Quality ⋈ Weather<br>on Date</p>
        </div>
        <div class="pipe-arrow">➜</div>
        <div class="pipe-node" style="border-color:var(--accent-orange)">
            <h4>5. ML & Stats Analysis</h4>
            <p>Pearson Correlation<br>RandomForestRegressor</p>
        </div>
    `;
}

function populateBDAConcepts() {
    const container = document.getElementById('bda-concepts');
    container.innerHTML = `
        <div class="concept-grid">
            <div class="concept-item">
                <h4>Volume, Variety, Velocity</h4>
                <p><strong>Volume:</strong> Processed over ${window.appData.kpi.total_records_processed.toLocaleString()} records.<br>
                <strong>Variety:</strong> Ingested structured CSVs and nested JSON schemas.<br>
                <strong>Velocity:</strong> Aggregated high-velocity hourly weather data into daily analytical formats.</p>
            </div>
            <div class="concept-item">
                <h4>Distributed ETL Pipeline</h4>
                <p>Used Pandas Vectorized operations to extract from heterogeneous sources, transform timestamps, handle missing values (sentinel nulls, interpolation), and load clean schemas for downstream analytics.</p>
            </div>
            <div class="concept-item">
                <h4>Multi-Source Data Fusion</h4>
                <p>Performed Pandas Inner and Outer merges across distinct datasets (Air Quality and Weather) using normalized date keys to enable cross-domain correlation discovery.</p>
            </div>
            <div class="concept-item">
                <h4>Machine Learning (Scikit-Learn)</h4>
                <p>Prepared data using numerical filtering and trained predictive models (LinearRegression & RandomForest) to predict PM2.5 levels based on meteorological features.</p>
            </div>
        </div>
    `;
}
