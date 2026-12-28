
//+------------------------------------------------------------------+
//|                  TradingBrainConnector.mq5                      |
//|                                                                  |
//| TRADING_BRAIN - MetaTrader 5 Market Data Connector               |
//|                                                                  |
//| Responsibilities:                                               |
//|  - Register connector with TRADING_BRAIN                         |
//|  - Send connector heartbeat                                      |
//|  - Collect completed M5 and M15 candles                          |
//|  - Submit authenticated candle data                              |
//|  - Report connection and terminal status                         |
//|                                                                  |
//| IMPORTANT:                                                       |
//|  - PAPER architecture only                                       |
//|  - No broker order placement                                     |
//|  - No strategy or indicator calculations                        |
//+------------------------------------------------------------------+
#property strict
#property version   "1.00"
#property description "TRADING_BRAIN MT5 Market Data Connector"
#property description "Market data transport and terminal monitoring only."

//+------------------------------------------------------------------+
//| INPUT CONFIGURATION                                              |
//+------------------------------------------------------------------+

input group "TRADING_BRAIN CONNECTION"

input string InpBackendURL =
   "https://trading-brain-backend-production.up.railway.app";

input string InpConnectorID =
   "mt5-terminal-01";

input string InpConnectorSecret =
   "";

input string InpConnectorVersion =
   "1.0.0";

input string InpAuthHeaderName =
   "X-Connector-Secret";


input group "MARKET DATA"

input string InpSymbols =
   "EURUSD,GBPUSD,XAUUSD";

input int InpInitialBars =
   300;

input int InpTimerSeconds =
   5;


input group "CONNECTION SETTINGS"

input int InpRequestTimeoutMs =
   15000;

input int InpHeartbeatIntervalSeconds =
   30;

input int InpMaxRetries =
   2;

input bool InpEnableLogging =
   true;


//+------------------------------------------------------------------+
//| GLOBAL STATE                                                     |
//+------------------------------------------------------------------+

string g_symbols[];

string g_last_m5_time[];
string g_last_m15_time[];

bool g_registered = false;
bool g_processing = false;

datetime g_last_heartbeat = 0;

string g_connection_status = "INITIALIZING";


//+------------------------------------------------------------------+
//| LOGGING                                                          |
//+------------------------------------------------------------------+

void LogMessage(string message)
{
   if(!InpEnableLogging)
      return;

   Print("[TRADING_BRAIN] ", message);
}


//+------------------------------------------------------------------+
//| STRING UTILITIES                                                 |
//+------------------------------------------------------------------+

string TrimString(string value)
{
   StringTrimLeft(value);
   StringTrimRight(value);

   return value;
}


string JsonEscape(string value)
{
   StringReplace(value, "\\", "\\\\");
   StringReplace(value, "\"", "\\\"");
   StringReplace(value, "\r", "\\r");
   StringReplace(value, "\n", "\\n");
   StringReplace(value, "\t", "\\t");

   return value;
}


string RemoveTrailingSlash(string value)
{
   while(StringLen(value) > 0)
   {
      int last = StringLen(value) - 1;

      if(StringGetCharacter(value, last) != '/')
         break;

      value = StringSubstr(value, 0, last);
   }

   return value;
}


//+------------------------------------------------------------------+
//| TIMEFRAME UTILITIES                                              |
//+------------------------------------------------------------------+

int GetTimeframeSeconds(ENUM_TIMEFRAMES timeframe)
{
   if(timeframe == PERIOD_M5)
      return 300;

   if(timeframe == PERIOD_M15)
      return 900;

   return 0;
}


string GetTimeframeName(ENUM_TIMEFRAMES timeframe)
{
   if(timeframe == PERIOD_M5)
      return "M5";

   if(timeframe == PERIOD_M15)
      return "M15";

   return "UNKNOWN";
}


// Convert broker-server timestamps to UTC using the
// current server/GMT offset. Historical broker DST changes
// should be checked against the broker's timestamp convention.
datetime ServerTimeToUTC(datetime server_time)
{
   int offset =
      (int)(TimeTradeServer() - TimeGMT());

   return server_time - offset;
}


string FormatUTC(datetime timestamp)
{
   MqlDateTime dt;

   TimeToStruct(timestamp, dt);

   return StringFormat(
      "%04d-%02d-%02dT%02d:%02d:%02d.000Z",
      dt.year,
      dt.mon,
      dt.day,
      dt.hour,
      dt.min,
      dt.sec
   );
}


//+------------------------------------------------------------------+
//| SYMBOL MANAGEMENT                                                |
//+------------------------------------------------------------------+

bool LoadSymbols()
{
   string raw[];

   int count = StringSplit(
      InpSymbols,
      ',',
      raw
   );

   if(count <= 0)
   {
      LogMessage("No symbols configured.");

      return false;
   }

   ArrayResize(g_symbols, count);

   ArrayResize(g_last_m5_time, count);

   ArrayResize(g_last_m15_time, count);

   for(int i = 0; i < count; i++)
   {
      g_symbols[i] = TrimString(raw[i]);

      g_last_m5_time[i] = "";

      g_last_m15_time[i] = "";

      if(g_symbols[i] == "")
         return false;
   }

   return true;
}


// Supports broker suffixes such as:
// EURUSD.a
// EURUSDm
// XAUUSD.pro

string ResolveSymbol(string requested)
{
   if(SymbolSelect(requested, true))
      return requested;

   int total = SymbolsTotal(false);

   for(int i = 0; i < total; i++)
   {
      string candidate = SymbolName(i, false);

      if(StringFind(candidate, requested) == 0)
      {
         if(SymbolSelect(candidate, true))
            return candidate;
      }
   }

   return "";
}


//+------------------------------------------------------------------+
//| HTTP TRANSPORT                                                   |
//+------------------------------------------------------------------+

bool HttpPost(
   string endpoint,
   string payload,
   string &response,
   int &http_code
)
{
   response = "";

   http_code = 0;

   string url =
      RemoveTrailingSlash(InpBackendURL)
      + endpoint;

   string headers =
      "Content-Type: application/json\r\n"
      "Accept: application/json\r\n";

   headers +=
      InpAuthHeaderName + ": "
      + InpConnectorSecret + "\r\n";

   char request_data[];

   char response_data[];

   int copied = StringToCharArray(
      payload,
      request_data,
      0,
      WHOLE_ARRAY,
      CP_UTF8
   );

   if(copied > 0)
      ArrayResize(request_data, copied - 1);

   string response_headers = "";

   for(int attempt = 0;
       attempt <= InpMaxRetries;
       attempt++)
   {
      ResetLastError();

      int result = WebRequest(
         "POST",
         url,
         headers,
         InpRequestTimeoutMs,
         request_data,
         response_data,
         response_headers
      );

      if(result == -1)
      {
         int error = GetLastError();

         LogMessage(
            "WebRequest failed. Error: "
            + IntegerToString(error)
         );

         http_code = 0;

         if(attempt < InpMaxRetries)
            Sleep(500);

         continue;
      }

      http_code = result;

      response = CharArrayToString(
         response_data,
         0,
         -1,
         CP_UTF8
      );

      if(result >= 200 && result < 300)
         return true;

      if(result == 401 || result == 403)
      {
         LogMessage(
            "Connector authentication rejected by backend."
         );

         break;
      }

      LogMessage(
         "Backend returned HTTP "
         + IntegerToString(result)
      );

      if(result >= 400 && result < 500)
         break;

      if(attempt < InpMaxRetries)
         Sleep(500);
   }

   return false;
}


//+------------------------------------------------------------------+
//| CONNECTOR REGISTRATION                                           |
//+------------------------------------------------------------------+

bool RegisterConnector()
{
   string payload = "{";

   payload += "\"schemaVersion\":1,";

   payload +=
      "\"connectorId\":\""
      + JsonEscape(InpConnectorID)
      + "\",";

   payload +=
      "\"version\":\""
      + JsonEscape(InpConnectorVersion)
      + "\",";

   payload +=
      "\"terminalStatus\":\"CONNECTED\",";

   payload += "\"platform\":\"MetaTrader5\"";

   payload += "}";

   string response;

   int http_code;

   bool success = HttpPost(
      "/api/v1/connector/register",
      payload,
      response,
      http_code
   );

   if(!success)
   {
      g_registered = false;

      g_connection_status = "UNAVAILABLE";

      LogMessage(
         "Connector registration failed."
      );

      return false;
   }

   g_registered = true;

   g_connection_status = "CONNECTED";

   LogMessage(
      "Connector registration successful."
   );

   return true;
}


//+------------------------------------------------------------------+
//| HEARTBEAT                                                        |
//+------------------------------------------------------------------+

bool SendHeartbeat()
{
   string payload = "{";

   payload += "\"schemaVersion\":1,";

   payload +=
      "\"connectorId\":\""
      + JsonEscape(InpConnectorID)
      + "\",";

   payload +=
      "\"version\":\""
      + JsonEscape(InpConnectorVersion)
      + "\",";

   payload +=
      "\"terminalStatus\":\"CONNECTED\",";

   payload +=
      "\"connectionStatus\":\""
      + JsonEscape(g_connection_status)
      + "\",";

   payload +=
      "\"terminal\":\""
      + JsonEscape(TerminalInfoString(
         TERMINAL_NAME
      ))
      + "\",";

   payload +=
      "\"serverTime\":\""
      + FormatUTC(TimeGMT())
      + "\"";

   payload += "}";

   string response;

   int http_code;

   bool success = HttpPost(
      "/api/v1/connector/heartbeat",
      payload,
      response,
      http_code
   );

   if(success)
   {
      g_last_heartbeat = TimeCurrent();

      g_connection_status = "CONNECTED";

      LogMessage("Heartbeat accepted.");

      return true;
   }

   g_connection_status = "RECONNECTING";

   LogMessage("Heartbeat failed.");

   return false;
}


//+------------------------------------------------------------------+
//| CANDLE SERIALIZATION                                             |
//+------------------------------------------------------------------+

string CandleToJson(
   MqlRates &rate,
   ENUM_TIMEFRAMES timeframe
)
{
   int duration = GetTimeframeSeconds(timeframe);

   datetime open_utc =
      ServerTimeToUTC(rate.time);

   datetime close_utc =
      open_utc + duration;

   string json = "{";

   json +=
      "\"openTime\":\""
      + FormatUTC(open_utc)
      + "\",";

   json +=
      "\"closeTime\":\""
      + FormatUTC(close_utc)
      + "\",";

   json +=
      "\"open\":"
      + DoubleToString(rate.open, 8)
      + ",";

   json +=
      "\"high\":"
      + DoubleToString(rate.high, 8)
      + ",";

   json +=
      "\"low\":"
      + DoubleToString(rate.low, 8)
      + ",";

   json +=
      "\"close\":"
      + DoubleToString(rate.close, 8)
      + ",";

   json +=
      "\"tickVolume\":"
      + IntegerToString((long)rate.tick_volume);

   json += "}";

   return json;
}


//+------------------------------------------------------------------+
//| COLLECT AND SEND CANDLES                                         |
//+------------------------------------------------------------------+

bool SendCandles(
   string symbol,
   ENUM_TIMEFRAMES timeframe,
   int symbol_index,
   bool initial_load
)
{
   int requested_bars = InpInitialBars;

   if(!initial_load)
      requested_bars = 2;

   if(requested_bars < 2)
      requested_bars = 2;

   MqlRates rates[];

   ArraySetAsSeries(rates, true);

   int copied = CopyRates(
      symbol,
      timeframe,
      1,
      requested_bars,
      rates
   );

   if(copied <= 0)
   {
      LogMessage(
         "Unable to collect candles for "
         + symbol + " "
         + GetTimeframeName(timeframe)
      );

      return false;
   }

   string &last_sent =
      (timeframe == PERIOD_M5)
      ? g_last_m5_time[symbol_index]
      : g_last_m15_time[symbol_index];

   string candles_json = "";

   int accepted = 0;

   string newest_time = "";

   // CopyRates with series indexing:
   // index 0 is the most recently completed candle.
   // Send oldest first so backend chronology is preserved.

   for(int i = copied - 1; i >= 0; i--)
   {
      datetime open_utc =
         ServerTimeToUTC(rates[i].time);

      string candle_time =
         FormatUTC(open_utc);

      if(!initial_load && candle_time <= last_sent)
         continue;

      if(newest_time == "")
         newest_time = candle_time;

      if(accepted > 0)
         candles_json += ",";

      candles_json += CandleToJson(
         rates[i],
         timeframe
      );

      accepted++;
   }

   if(accepted == 0)
      return true;

   string payload = "{";

   payload += "\"schemaVersion\":1,";

   payload +=
      "\"connectorId\":\""
      + JsonEscape(InpConnectorID)
      + "\",";

   payload +=
      "\"symbol\":\""
      + JsonEscape(symbol)
      + "\",";

   payload +=
      "\"timeframe\":\""
      + GetTimeframeName(timeframe)
      + "\",";

   payload +=
      "\"candles\":["
      + candles_json
      + "]";

   payload += "}";

   string response;

   int http_code;

   bool success = HttpPost(
      "/api/v1/market/candles",
      payload,
      response,
      http_code
   );

   if(!success)
   {
      LogMessage(
         "Candle submission failed: "
         + symbol + " "
         + GetTimeframeName(timeframe)
      );

      return false;
   }

   // Update cursor only after backend acceptance.
   // The last sent timestamp must be the newest candle.

   datetime latest_time =
      ServerTimeToUTC(rates[0].time);

   last_sent = FormatUTC(latest_time);

   LogMessage(
      "Accepted "
      + IntegerToString(accepted)
      + " candles: "
      + symbol + " "
      + GetTimeframeName(timeframe)
   );

   return true;
}


//+------------------------------------------------------------------+
//| MARKET DATA PROCESSING                                           |
//+------------------------------------------------------------------+

void ProcessMarketData()
{
   if(!g_registered)
      return;

   for(int i = 0; i < ArraySize(g_symbols); i++)
   {
      string symbol = ResolveSymbol(g_symbols[i]);

      if(symbol == "")
      {
         LogMessage(
            "Symbol unavailable: "
            + g_symbols[i]
         );

         continue;
      }

      bool initial_m5 =
         (g_last_m5_time[i] == "");

      bool initial_m15 =
         (g_last_m15_time[i] == "");

      SendCandles(
         symbol,
         PERIOD_M5,
         i,
         initial_m5
      );

      SendCandles(
         symbol,
         PERIOD_M15,
         i,
         initial_m15
      );
   }
}


//+------------------------------------------------------------------+
//| TIMER EVENT                                                      |
//+------------------------------------------------------------------+

void OnTimer()
{
   if(g_processing)
      return;

   g_processing = true;

   if(!g_registered)
   {
      RegisterConnector();

      g_processing = false;

      return;
   }

   datetime now = TimeCurrent();

   if(
      g_last_heartbeat == 0 ||
      now - g_last_heartbeat >=
      InpHeartbeatIntervalSeconds
   )
   {
      SendHeartbeat();
   }

   ProcessMarketData();

   g_processing = false;
}


//+------------------------------------------------------------------+
//| EXPERT ADVISOR INITIALIZATION                                    |
//+------------------------------------------------------------------+

int OnInit()
{
   LogMessage("Initializing MT5 connector.");

   if(InpBackendURL == "" ||
      StringFind(InpBackendURL, "https://") != 0)
   {
      Print(
         "[TRADING_BRAIN] ERROR: "
         "A valid HTTPS backend URL is required."
      );

      return INIT_PARAMETERS_INCORRECT;
   }

   if(InpConnectorID == "")
   {
      Print(
         "[TRADING_BRAIN] ERROR: "
         "Connector ID is required."
      );

      return INIT_PARAMETERS_INCORRECT;
   }

   if(InpConnectorSecret == "")
   {
      Print(
         "[TRADING_BRAIN] ERROR: "
         "Connector secret is required."
      );

      return INIT_PARAMETERS_INCORRECT;
   }

   if(InpAuthHeaderName == "")
   {
      Print(
         "[TRADING_BRAIN] ERROR: "
         "Authentication header name is required."
      );

      return INIT_PARAMETERS_INCORRECT;
   }

   if(InpInitialBars < 2 ||
      InpTimerSeconds < 1 ||
      InpHeartbeatIntervalSeconds < 5 ||
      InpRequestTimeoutMs < 1000 ||
      InpMaxRetries < 0)
   {
      Print(
         "[TRADING_BRAIN] ERROR: "
         "Invalid connector configuration."
      );

      return INIT_PARAMETERS_INCORRECT;
   }

   if(!LoadSymbols())
   {
      Print(
         "[TRADING_BRAIN] ERROR: "
         "Unable to load configured symbols."
      );

      return INIT_PARAMETERS_INCORRECT;
   }

   for(int i = 0; i < ArraySize(g_symbols); i++)
   {
      string symbol = ResolveSymbol(g_symbols[i]);

      if(symbol == "")
      {
         Print(
            "[TRADING_BRAIN] WARNING: "
            "Symbol not currently available: ",
            g_symbols[i]
         );
      }
      else
      {
         LogMessage(
            "Symbol selected: " + symbol
         );
      }
   }

   EventSetTimer(InpTimerSeconds);

   g_connection_status = "CONNECTING";

   LogMessage(
      "Connector initialized. Starting registration."
   );

   RegisterConnector();

   return INIT_SUCCEEDED;
}


//+------------------------------------------------------------------+
//| EXPERT ADVISOR DEINITIALIZATION                                  |
//+------------------------------------------------------------------+

void OnDeinit(const int reason)
{
   EventKillTimer();

   g_connection_status = "DISCONNECTED";

   LogMessage(
      "Connector stopped. Reason: "
      + IntegerToString(reason)
   );
}


//+------------------------------------------------------------------+
//| PRICE EVENT                                                      |
//+------------------------------------------------------------------+

void OnTick()
{
   // Intentionally empty.
   // Market data collection is controlled by OnTimer.
   // This prevents processing every incoming price tick.
}


//+------------------------------------------------------------------+
//| END OF FILE                                                      |
//+------------------------------------------------------------------+
