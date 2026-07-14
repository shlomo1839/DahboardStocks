import { useState, useEffect } from 'react';
import { io } from 'socket.io-client';
import './App.css';

interface Stock {
  symbol: string;
  name: string;
  price: number;
  change: number;
  changePercent: number;
}

// Initial state, before data arrives from Kafka
const initialStocks: Stock[] = [];

// Connect to our Node.js WebSocket server
const socket = io('http://localhost:4000');

function App() {
  const [stocks, setStocks] = useState<Stock[]>(initialStocks);

  useEffect(() => {
    // Listen for 'stock-update' events from the WebSocket server (coming from Kafka)
    socket.on('stock-update', (newStocksData: Stock[]) => {
      setStocks(newStocksData);
    });

    // Cleanup interval on unmount
    return () => {
      socket.off('stock-update');
    };
  }, []);

  return (
    <div className="dashboard-container">
      <header className="dashboard-header">
        <h1>Real Time Stocks Dashboard</h1>
        <p>By Shlomo </p>
      </header>
      
      
      <main className="stocks-grid">
        {stocks.length === 0 ? (
          <div style={{ textAlign: 'center', gridColumn: '1 / -1' }}>
            <p>Waiting for data from Kafka server...</p>
          </div>
        ) : (
          stocks.map(stock => (
            <div key={stock.symbol} className="stock-card">
              <div className="stock-header">
                <h2>{stock.symbol}</h2>
                <span className="stock-name">{stock.name}</span>
              </div>
              
              <div className="stock-price-section">
                <span className="stock-price">${stock.price.toFixed(2)}</span>
              </div>
              
              <div className={`stock-change ${stock.change >= 0 ? 'positive' : 'negative'}`}>
                <span className="change-arrow">{stock.change >= 0 ? '▲' : '▼'}</span>
                <span>{Math.abs(stock.change).toFixed(2)}</span>
                <span>({Math.abs(stock.changePercent).toFixed(2)}%)</span>
              </div>
            </div>
          ))
        )}
      </main>
    </div>
  );
}

export default App;
