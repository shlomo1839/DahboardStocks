import { Kafka } from 'kafkajs';
import YahooFinance from 'yahoo-finance2';

const yahooFinance = new YahooFinance();

const kafka = new Kafka({
  clientId: 'stock-producer',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();

// Stocks for Follow up
const symbols = ['AAPL', 'GOOGL', 'TSLA', 'AMZN', 'MSFT', 'NVDA'];

const run = async () => {
  await producer.connect();
  console.log('Producer connected to Kafka');

  // changed to 5 seconds to not flood the API of yahoo
  setInterval(async () => {
    try {
      // מושך נתונים אמיתיים מ-Yahoo Finance
      const quotes = await Promise.all(
        symbols.map(symbol => yahooFinance.quote(symbol))
      );

      // מסדר את הנתונים לפי המבנה (Interface) שבנינו ב-React
      const currentStocks = quotes.map(quote => ({
        symbol: quote.symbol,
        name: quote.shortName || quote.longName || quote.symbol,
        price: quote.regularMarketPrice || 0,
        change: quote.regularMarketChange || 0,
        changePercent: quote.regularMarketChangePercent || 0
      }));

      // שולח את הנתונים החדשים לנושא (Topic) בקפקא
      await producer.send({
        topic: 'stock-prices',
        messages: [
          { value: JSON.stringify(currentStocks) },
        ],
      });
      
      console.log('Sent REAL stock data to Kafka at ' + new Date().toLocaleTimeString());
    } catch (err) {
      console.error('Failed to fetch data or send messages', err);
    }
  }, 5000);
};

run().catch(console.error);
