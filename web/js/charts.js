/**
 * Delhi Urban Intelligence — Charts Configuration
 * Uses Chart.js to render all visualizations based on PySpark dashboard_data.js
 */

window.initAllCharts = function(data) {
    console.log("Initializing Charts...");

    // Chart.js Global Defaults
    Chart.defaults.color = '#94a3b8';
    Chart.defaults.font.family = "'Inter', sans-serif";
    Chart.defaults.plugins.tooltip.backgroundColor = 'rgba(15, 23, 42, 0.9)';
    Chart.defaults.plugins.tooltip.titleColor = '#f8fafc';
    Chart.defaults.plugins.tooltip.padding = 12;
    Chart.defaults.plugins.tooltip.cornerRadius = 8;
    Chart.defaults.plugins.tooltip.displayColors = true;

    // Common Grid Options for Dark Theme
    const gridOptions = {
        color: 'rgba(255, 255, 255, 0.05)',
        tickColor: 'transparent'
    };

    // Helper to get array from data objects
    const mapCol = (arr, col) => arr.map(item => item[col]);

    /* ============================================================
       TAB 1: OVERVIEW CHARTS
       ============================================================ */

    // 1. Yearly PM2.5 Trend (Line)
    const ctxYearlyPm25 = document.getElementById('chart-yearly-pm25').getContext('2d');
    new Chart(ctxYearlyPm25, {
        type: 'line',
        data: {
            labels: mapCol(data.yearly_trends, 'year'),
            datasets: [{
                label: 'Avg PM2.5',
                data: mapCol(data.yearly_trends, 'avg_pm25'),
                borderColor: '#f97316',
                backgroundColor: 'rgba(249, 115, 22, 0.1)',
                borderWidth: 2,
                fill: true,
                tension: 0.4
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            scales: {
                y: { grid: gridOptions, beginAtZero: true, title: {display: true, text: 'µg/m³'} },
                x: { grid: gridOptions }
            }
        }
    });

    // 2. AQI Category Donut
    const ctxAqiDonut = document.getElementById('chart-aqi-donut').getContext('2d');
    const aqiLabels = mapCol(data.aqi_categories, 'category');
    // Map colors to India AQI standard categories
    const aqiColors = aqiLabels.map(cat => {
        if(cat==='Good') return '#34d399';
        if(cat==='Satisfactory') return '#10b981';
        if(cat==='Moderate') return '#fbbf24';
        if(cat==='Poor') return '#f97316';
        if(cat==='Very Poor') return '#ef4444';
        if(cat==='Severe') return '#7f1d1d';
        return '#64748b';
    });

    new Chart(ctxAqiDonut, {
        type: 'doughnut',
        data: {
            labels: aqiLabels,
            datasets: [{
                data: mapCol(data.aqi_categories, 'count'),
                backgroundColor: aqiColors,
                borderWidth: 0
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { position: 'right' }
            },
            cutout: '70%'
        }
    });

    // 3. Monthly Overview (Bar)
    const ctxMonthlyOver = document.getElementById('chart-monthly-overview').getContext('2d');
    // Filter to last 2 years for clarity
    const recentMonthly = data.monthly_trends.slice(-24);
    
    new Chart(ctxMonthlyOver, {
        type: 'bar',
        data: {
            labels: recentMonthly.map(m => `${m.year}-${m.month.toString().padStart(2, '0')}`),
            datasets: [
                {
                    label: 'PM2.5',
                    data: mapCol(recentMonthly, 'avg_pm25'),
                    backgroundColor: '#ef4444',
                    borderRadius: 4
                },
                {
                    label: 'PM10',
                    data: mapCol(recentMonthly, 'avg_pm10'),
                    backgroundColor: '#fbbf24',
                    borderRadius: 4
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            scales: {
                y: { grid: gridOptions },
                x: { grid: gridOptions }
            }
        }
    });

    /* ============================================================
       TAB 2: AIR QUALITY DEEP DIVE
       ============================================================ */

    // 1. Multi-Pollutant (Line)
    const ctxMultiPol = document.getElementById('chart-pollutant-timeseries').getContext('2d');
    new Chart(ctxMultiPol, {
        type: 'line',
        data: {
            labels: recentMonthly.map(m => `${m.year}-${m.month}`),
            datasets: [
                {
                    label: 'PM2.5',
                    data: mapCol(recentMonthly, 'avg_pm25'),
                    borderColor: '#ef4444', tension: 0.4
                },
                {
                    label: 'PM10',
                    data: mapCol(recentMonthly, 'avg_pm10'),
                    borderColor: '#f97316', tension: 0.4
                },
                {
                    label: 'NO2',
                    data: mapCol(recentMonthly, 'avg_no2'),
                    borderColor: '#3b82f6', tension: 0.4
                },
                {
                    label: 'O3',
                    data: mapCol(recentMonthly, 'avg_o3'),
                    borderColor: '#10b981', tension: 0.4
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            scales: { y: { grid: gridOptions }, x: { grid: gridOptions } },
            elements: { point: { radius: 0, hitRadius: 10, hoverRadius: 4 } }
        }
    });

    // 2. Seasonal Comparison (Bar)
    const ctxSeason = document.getElementById('chart-seasonal').getContext('2d');
    const seasons = Object.keys(data.seasonal_stats);
    new Chart(ctxSeason, {
        type: 'bar',
        data: {
            labels: seasons,
            datasets: [
                {
                    label: 'Avg PM2.5',
                    data: seasons.map(s => data.seasonal_stats[s].avg_pm25),
                    backgroundColor: ['#60a5fa', '#34d399', '#f87171', '#fbbf24'],
                    borderRadius: 4
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            scales: { y: { grid: gridOptions }, x: { grid: gridOptions } }
        }
    });

    // 3. Year-over-Year PM2.5 comparison (Line)
    const ctxYoy = document.getElementById('chart-yearly-comparison').getContext('2d');
    
    // Group monthly data by month to overlap years
    const months = Array.from({length: 12}, (_, i) => i + 1);
    const datasets = [];
    const colors = ['#3b82f6', '#14b8a6', '#f97316', '#ef4444', '#8b5cf6'];
    
    // Take last 4 years
    const recentYears = [...new Set(mapCol(data.monthly_trends, 'year'))].slice(-4);
    
    recentYears.forEach((year, idx) => {
        const yearData = data.monthly_trends.filter(d => d.year === year);
        const plotData = months.map(m => {
            const found = yearData.find(d => d.month === m);
            return found ? found.avg_pm25 : null;
        });
        
        datasets.push({
            label: `${year}`,
            data: plotData,
            borderColor: colors[idx % colors.length],
            tension: 0.4
        });
    });

    new Chart(ctxYoy, {
        type: 'line',
        data: {
            labels: ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'],
            datasets: datasets
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            scales: { y: { grid: gridOptions }, x: { grid: gridOptions } }
        }
    });

    /* ============================================================
       TAB 3: WEATHER
       ============================================================ */

    const recentWx = data.monthly_weather.slice(-24);

    // 1. Temp Monthly (Line)
    const ctxTemp = document.getElementById('chart-temp-monthly').getContext('2d');
    new Chart(ctxTemp, {
        type: 'line',
        data: {
            labels: recentWx.map(m => `${m.year}-${m.month}`),
            datasets: [{
                label: 'Avg Temperature (°C)',
                data: mapCol(recentWx, 'avg_temp'),
                borderColor: '#fbbf24',
                backgroundColor: 'rgba(251, 191, 36, 0.1)',
                fill: true,
                tension: 0.4
            }]
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            scales: { y: { grid: gridOptions }, x: { grid: gridOptions } }
        }
    });

    // 2. Weather Conditions (Bar)
    const ctxWxCond = document.getElementById('chart-weather-conditions').getContext('2d');
    const topConds = data.weather_conditions.slice(0, 8);
    new Chart(ctxWxCond, {
        type: 'bar',
        data: {
            labels: mapCol(topConds, 'condition'),
            datasets: [{
                label: 'Frequency (Hours)',
                data: mapCol(topConds, 'count'),
                backgroundColor: '#3b82f6',
                borderRadius: 4
            }]
        },
        options: {
            indexAxis: 'y',
            responsive: true, maintainAspectRatio: false,
            scales: { x: { grid: gridOptions }, y: { grid: gridOptions } }
        }
    });

    // 3. Visibility (Line)
    const ctxVis = document.getElementById('chart-visibility').getContext('2d');
    new Chart(ctxVis, {
        type: 'line',
        data: {
            labels: recentWx.map(m => `${m.year}-${m.month}`),
            datasets: [{
                label: 'Visibility (km)',
                data: mapCol(recentWx, 'avg_visibility'),
                borderColor: '#14b8a6', tension: 0.4
            }]
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            scales: { y: { grid: gridOptions }, x: { grid: gridOptions } }
        }
    });

    // 4. Wind Speed (Line)
    const ctxWind = document.getElementById('chart-wind').getContext('2d');
    new Chart(ctxWind, {
        type: 'line',
        data: {
            labels: recentWx.map(m => `${m.year}-${m.month}`),
            datasets: [{
                label: 'Wind Speed (km/h)',
                data: mapCol(recentWx, 'avg_wind_speed'),
                borderColor: '#8b5cf6', tension: 0.4
            }]
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            scales: { y: { grid: gridOptions }, x: { grid: gridOptions } }
        }
    });

    /* ============================================================
       TAB 4: TRAFFIC
       ============================================================ */

    // 1. Most Congested Streets (Horizontal Bar)
    const ctxCongested = document.getElementById('chart-congested-streets').getContext('2d');
    const topTraffic = data.traffic_rankings.slice(0, 15);
    new Chart(ctxCongested, {
        type: 'bar',
        data: {
            labels: mapCol(topTraffic, 'street_name'),
            datasets: [
                {
                    label: 'Morning Speed (km/h)',
                    data: mapCol(topTraffic, 'morning_speed'),
                    backgroundColor: '#14b8a6'
                },
                {
                    label: 'Evening Speed (km/h)',
                    data: mapCol(topTraffic, 'evening_speed'),
                    backgroundColor: '#ef4444'
                }
            ]
        },
        options: {
            indexAxis: 'y',
            responsive: true, maintainAspectRatio: false,
            scales: { x: { grid: gridOptions }, y: { grid: gridOptions, ticks: {font:{size:10}} } }
        }
    });

    // 2. Scatter Morning vs Evening Speed
    const ctxSpeedScat = document.getElementById('chart-speed-scatter').getContext('2d');
    new Chart(ctxSpeedScat, {
        type: 'scatter',
        data: {
            datasets: [{
                label: 'Streets',
                data: data.traffic_scatter.map(s => ({x: s.morning_speed, y: s.evening_speed})),
                backgroundColor: 'rgba(59, 130, 246, 0.6)',
                borderColor: '#3b82f6'
            }]
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            scales: {
                x: { grid: gridOptions, title: {display: true, text: 'Morning Speed (km/h)'} },
                y: { grid: gridOptions, title: {display: true, text: 'Evening Speed (km/h)'} }
            },
            plugins: {
                tooltip: {
                    callbacks: {
                        label: (ctx) => {
                            const point = data.traffic_scatter[ctx.dataIndex];
                            return `${point.street_name}: AM ${point.morning_speed}, PM ${point.evening_speed}`;
                        }
                    }
                }
            }
        }
    });

    // 3. Congestion Ratio Distribution (Histogram simulation via Bar)
    const ctxRatio = document.getElementById('chart-speed-distribution').getContext('2d');
    
    // Create bins for congestion ratio
    const ratios = mapCol(data.traffic_rankings, 'congestion_ratio');
    const bins = [0.8, 1.0, 1.2, 1.4, 1.6, 1.8, 2.0, 3.0];
    const binCounts = Array(bins.length).fill(0);
    
    ratios.forEach(r => {
        for(let i=0; i<bins.length; i++) {
            if(r <= bins[i] || (i===bins.length-1 && r>bins[i])) {
                binCounts[i]++;
                break;
            }
        }
    });

    new Chart(ctxRatio, {
        type: 'bar',
        data: {
            labels: ['<0.8x', '0.8-1x', '1-1.2x', '1.2-1.4x', '1.4-1.6x', '1.6-1.8x', '1.8-2x', '>2.0x'],
            datasets: [{
                label: '# of Streets',
                data: binCounts,
                backgroundColor: '#8b5cf6',
                borderWidth: 1, borderColor: 'rgba(255,255,255,0.1)', barPercentage: 1.0, categoryPercentage: 1.0
            }]
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            scales: { y: { grid: gridOptions }, x: { grid: gridOptions } }
        }
    });

    /* ============================================================
       TAB 5: CORRELATION (SCATTER PLOTS)
       ============================================================ */

    // Sample down scatter data to max 1000 points to avoid rendering lag
    const sampledScatter = data.scatter_data.filter((_, i) => i % Math.ceil(data.scatter_data.length / 500) === 0);

    const scatterOptions = {
        responsive: true, maintainAspectRatio: false,
        elements: { point: { radius: 3, hoverRadius: 5 } },
        scales: {
            x: { grid: gridOptions },
            y: { grid: gridOptions, title: {display: true, text: 'PM2.5'} }
        }
    };

    // 1. PM2.5 vs Temp
    const ctxCorrTemp = document.getElementById('chart-scatter-temp').getContext('2d');
    new Chart(ctxCorrTemp, {
        type: 'scatter',
        data: {
            datasets: [{
                label: 'Days',
                data: sampledScatter.map(d => ({x: d.avg_temp, y: d.pm25})),
                backgroundColor: 'rgba(249, 115, 22, 0.4)'
            }]
        },
        options: { ...scatterOptions, scales: { ...scatterOptions.scales, x: { ...scatterOptions.scales.x, title: {display: true, text: 'Temperature (°C)'} } } }
    });

    // 2. PM2.5 vs Humidity
    const ctxCorrHum = document.getElementById('chart-scatter-humidity').getContext('2d');
    new Chart(ctxCorrHum, {
        type: 'scatter',
        data: {
            datasets: [{
                label: 'Days',
                data: sampledScatter.map(d => ({x: d.avg_humidity, y: d.pm25})),
                backgroundColor: 'rgba(52, 211, 153, 0.4)'
            }]
        },
        options: { ...scatterOptions, scales: { ...scatterOptions.scales, x: { ...scatterOptions.scales.x, title: {display: true, text: 'Humidity (%)'} } } }
    });

    // 3. PM2.5 vs Wind
    const ctxCorrWind = document.getElementById('chart-scatter-wind').getContext('2d');
    new Chart(ctxCorrWind, {
        type: 'scatter',
        data: {
            datasets: [{
                label: 'Days',
                data: sampledScatter.map(d => ({x: d.avg_wind_speed, y: d.pm25})),
                backgroundColor: 'rgba(139, 92, 246, 0.4)'
            }]
        },
        options: { ...scatterOptions, scales: { ...scatterOptions.scales, x: { ...scatterOptions.scales.x, title: {display: true, text: 'Wind Speed (km/h)'} } } }
    });

    // 4. PM2.5 vs Visibility
    const ctxCorrVis = document.getElementById('chart-scatter-visibility').getContext('2d');
    new Chart(ctxCorrVis, {
        type: 'scatter',
        data: {
            datasets: [{
                label: 'Days',
                data: sampledScatter.map(d => ({x: d.avg_visibility, y: d.pm25})),
                backgroundColor: 'rgba(20, 184, 166, 0.4)'
            }]
        },
        options: { ...scatterOptions, scales: { ...scatterOptions.scales, x: { ...scatterOptions.scales.x, title: {display: true, text: 'Visibility (km)'} } } }
    });

    /* ============================================================
       TAB 6: PIPELINE & ML
       ============================================================ */

    if (data.ml_results.error) {
        document.getElementById('chart-ml-comparison').parentElement.innerHTML = `<div style="padding:2rem;text-align:center;color:var(--text-muted)">ML Data Not Available</div>`;
        document.getElementById('chart-ml-predictions').parentElement.innerHTML = ``;
        document.getElementById('chart-feature-importance').parentElement.innerHTML = ``;
    } else {
        // ML Comparison
        const ctxMlComp = document.getElementById('chart-ml-comparison').getContext('2d');
        new Chart(ctxMlComp, {
            type: 'bar',
            data: {
                labels: ['Linear Regression', 'Random Forest'],
                datasets: [
                    {
                        label: 'RMSE (Lower is Better)',
                        data: [data.ml_results.linear_regression.rmse, data.ml_results.random_forest.rmse],
                        backgroundColor: '#ef4444'
                    },
                    {
                        label: 'R² Score (Higher is Better)',
                        data: [data.ml_results.linear_regression.r2, data.ml_results.random_forest.r2],
                        backgroundColor: '#34d399'
                    }
                ]
            },
            options: {
                responsive: true, maintainAspectRatio: false,
                scales: { y: { grid: gridOptions } }
            }
        });

        // Actual vs Predicted Line Plot
        const ctxMlPred = document.getElementById('chart-ml-predictions').getContext('2d');
        new Chart(ctxMlPred, {
            type: 'line',
            data: {
                labels: Array.from({length: data.ml_results.predictions.length}, (_, i) => i + 1),
                datasets: [
                    {
                        label: 'Actual PM2.5',
                        data: mapCol(data.ml_results.predictions, 'actual'),
                        borderColor: '#94a3b8', borderDash: [5, 5], tension: 0.1
                    },
                    {
                        label: 'Random Forest Predicted',
                        data: mapCol(data.ml_results.predictions, 'predicted'),
                        borderColor: '#3b82f6', tension: 0.1, backgroundColor: 'rgba(59, 130, 246, 0.1)', fill: true
                    }
                ]
            },
            options: {
                responsive: true, maintainAspectRatio: false,
                scales: { y: { grid: gridOptions }, x: { display: false } },
                elements: { point: { radius: 2 } }
            }
        });

        // Feature Importance
        const ctxFeat = document.getElementById('chart-feature-importance').getContext('2d');
        const feats = data.ml_results.random_forest.feature_importance;
        
        // Clean display names
        const labels = Object.keys(feats).map(k => k.replace('avg_', '').replace('_', ' ').toUpperCase());
        
        new Chart(ctxFeat, {
            type: 'bar',
            data: {
                labels: labels,
                datasets: [{
                    label: 'Importance Score',
                    data: Object.values(feats),
                    backgroundColor: '#8b5cf6',
                    borderRadius: 4
                }]
            },
            options: {
                indexAxis: 'y',
                responsive: true, maintainAspectRatio: false,
                scales: { x: { grid: gridOptions, beginAtZero: true }, y: { grid: gridOptions } }
            }
        });
    }
};
