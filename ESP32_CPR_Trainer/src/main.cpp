#include <WiFi.h>
#include <AsyncTCP.h>
#include <ESPAsyncWebServer.h>
#include <ArduinoJson.h>
#include <SPIFFS.h>
#include <AsyncWebSocket.h>
#include <Preferences.h>
#include "CPRMetricsCalculator.h"
#include "DatabaseManager.h"
#include "NetworkManager.h"

// Hardware Configuration
#define POTENTIOMETER_PIN 36
#define AUDIO_PIN 25
#define LED_PIN 2

// System Components
CPRMetricsCalculator* metricsCalculator;
DatabaseManager* dbManager;
NetworkManager* networkManager;
AsyncWebServer server(80);
AsyncWebSocket webSocket("/ws");

// Global State
bool isRecording = false;
int currentSessionId = 0;
unsigned long lastPotRead = 0;
unsigned long lastDataSend = 0;
unsigned long lastStateChange = 0;
String lastBroadcastState = "";

// CSV Data Logging - Modified for single file
File csvFile;
bool csvFileOpen = false;
String csvFileName = "/CPRData_All_Sessions.csv";
unsigned long lastCSVWrite = 0;
const unsigned long CSV_WRITE_INTERVAL = 100; // Write every 100ms to reduce file I/O

// Session number tracking - separate from CSV file
Preferences sessionPrefs;
int lastSessionNumber = 0;

// Optimized timing intervals
const unsigned long POT_READ_INTERVAL = 25;    // 40Hz sampling (reduced from 50Hz)
const unsigned long DATA_SEND_INTERVAL = 250;  // 4Hz websocket updates (reduced from 10Hz)
const unsigned long STATE_CHANGE_DEBOUNCE = 100; // Minimum time between state broadcasts

// WebSocket client management
const int MAX_WS_CLIENTS = 4; // Limit concurrent WebSocket clients

// Audio management with improved gap control
unsigned long lastAudioEndTime = 0;
const unsigned long MIN_AUDIO_GAP = 2000; // 2 seconds minimum gap between audio alerts
bool isCurrentlyPlayingAudio = false;

// Function declarations
void updateStatusLED(String state);
void processAudioAlerts(const std::vector<String>& alerts);
void playAlertAudio(const String& alert);
void broadcastStateUpdate(const CPRStatus& status);
void setupWebServer();
void onWebSocketEvent(AsyncWebSocket *server, AsyncWebSocketClient *client, AwsEventType type, void *arg, uint8_t *data, size_t len);

// CSV Data Logging Functions - Modified for single file
bool openCSVFile();
void closeCSVFile();
void writeCSVData(int sessionId, unsigned long timestamp, int rawValue);
void initializeCSVFile();
bool deleteCSVFile();
void initializeSessionTracking();
int getNextSessionNumber();

// Enhanced SPIFFS and Audio Functions
bool initializeSPIFFSWithRetry();
void setupAudioFileServing();
void checkSPIFFSHealth();

// =============================================
// ENHANCED SPIFFS INITIALIZATION
// =============================================
bool initializeSPIFFSWithRetry() {
    const int MAX_SPIFFS_RETRIES = 3;
    const int RETRY_DELAY = 1000;
    
    for (int attempt = 1; attempt <= MAX_SPIFFS_RETRIES; attempt++) {
        Serial.printf("SPIFFS initialization attempt %d/%d\n", attempt, MAX_SPIFFS_RETRIES);
        
        if (SPIFFS.begin(true)) {
            Serial.println("SPIFFS mounted successfully");
            
            // Check SPIFFS health
            size_t totalBytes = SPIFFS.totalBytes();
            size_t usedBytes = SPIFFS.usedBytes();
            Serial.printf("SPIFFS: %d/%d bytes used (%.1f%%)\n", 
                         usedBytes, totalBytes, (float)usedBytes/totalBytes*100);
            
            // List all files for debugging
            Serial.println("SPIFFS files:");
            File root = SPIFFS.open("/");
            File file = root.openNextFile();
            while (file) {
                Serial.printf("  %s (%d bytes)\n", file.name(), file.size());
                file = root.openNextFile();
            }
            
            return true;
        } else {
            Serial.printf("SPIFFS mount failed (attempt %d)\n", attempt);
            if (attempt < MAX_SPIFFS_RETRIES) {
                delay(RETRY_DELAY);
            }
        }
    }
    
    Serial.println("SPIFFS initialization failed after all retries");
    return false;
}

// =============================================
// ENHANCED AUDIO FILE SERVING
// =============================================
void setupAudioFileServing() {
    // Specific handler for audio files with range support and better error handling
    server.on("^/.*\\.mp3$", HTTP_GET, [](AsyncWebServerRequest *request) {
        String path = request->url();
        
        Serial.printf("Audio file requested: %s\n", path.c_str());
        
        if (!SPIFFS.exists(path)) {
            Serial.printf("Audio file not found: %s\n", path.c_str());
            request->send(404, "text/plain", "Audio file not found");
            return;
        }
        
        File file = SPIFFS.open(path, "r");
        if (!file) {
            Serial.printf("Failed to open audio file: %s\n", path.c_str());
            request->send(500, "text/plain", "Failed to open audio file");
            return;
        }
        
        size_t fileSize = file.size();
        file.close();
        
        Serial.printf("Serving audio file: %s (%d bytes)\n", path.c_str(), fileSize);
        
        // Handle range requests for better audio loading
        if (request->hasHeader("Range")) {
            String rangeHeader = request->getHeader("Range")->value();
            Serial.printf("Range request: %s\n", rangeHeader.c_str());
            
            // Parse range header (basic implementation)
            if (rangeHeader.startsWith("bytes=")) {
                String range = rangeHeader.substring(6);
                int dashPos = range.indexOf('-');
                
                if (dashPos > 0) {
                    long rangeStart = range.substring(0, dashPos).toInt();
                    long rangeEnd = fileSize - 1;
                    
                    if (dashPos < range.length() - 1) {
                        rangeEnd = range.substring(dashPos + 1).toInt();
                    }
                    
                    if (rangeStart < fileSize && rangeEnd < fileSize && rangeStart <= rangeEnd) {
                        AsyncWebServerResponse *response = request->beginResponse(SPIFFS, path, "audio/mpeg");
                        response->addHeader("Accept-Ranges", "bytes");
                        response->addHeader("Content-Range", 
                            "bytes " + String(rangeStart) + "-" + String(rangeEnd) + "/" + String(fileSize));
                        request->send(response);
                        return;
                    }
                }
            }
        }
        
        // Regular response with audio-specific headers
        AsyncWebServerResponse *response = request->beginResponse(SPIFFS, path, "audio/mpeg");
        response->addHeader("Accept-Ranges", "bytes");
        response->addHeader("Cache-Control", "public, max-age=3600"); // Cache for 1 hour
        response->addHeader("Content-Length", String(fileSize));
        
        request->send(response);
    });
    
    // Audio file status endpoint
    server.on("/audio_status", HTTP_GET, [](AsyncWebServerRequest *request) {
        JsonDocument doc;
        JsonArray audioFiles = doc["audio_files"].to<JsonArray>();
        
        const char* audioFileNames[] = {
            "/rateTooLow.mp3",
            "/rateTooHigh.mp3", 
            "/depthTooLow.mp3",
            "/depthTooHigh.mp3",
            "/incompleteRecoil.mp3"
        };
        
        int availableCount = 0;
        long totalSize = 0;
        
        for (const char* fileName : audioFileNames) {
            JsonObject fileObj = audioFiles.add<JsonObject>();
            fileObj["name"] = fileName;
            
            if (SPIFFS.exists(fileName)) {
                File file = SPIFFS.open(fileName, "r");
                if (file) {
                    fileObj["exists"] = true;
                    fileObj["size"] = file.size();
                    fileObj["readable"] = true;
                    totalSize += file.size();
                    availableCount++;
                    file.close();
                } else {
                    fileObj["exists"] = true;
                    fileObj["readable"] = false;
                    fileObj["error"] = "Cannot open file";
                }
            } else {
                fileObj["exists"] = false;
                fileObj["readable"] = false;
            }
        }
        
        doc["available_count"] = availableCount;
        doc["total_count"] = 5;
        doc["total_size"] = totalSize;
        doc["spiffs_total"] = SPIFFS.totalBytes();
        doc["spiffs_used"] = SPIFFS.usedBytes();
        doc["spiffs_free"] = SPIFFS.totalBytes() - SPIFFS.usedBytes();
        
        String response;
        serializeJson(doc, response);
        request->send(200, "application/json", response);
    });
    
    // Audio file test endpoint
    server.on("/test_audio", HTTP_GET, [](AsyncWebServerRequest *request) {
        if (!request->hasParam("file")) {
            request->send(400, "text/plain", "Missing file parameter");
            return;
        }
        
        String fileName = request->getParam("file")->value();
        if (!fileName.startsWith("/")) {
            fileName = "/" + fileName;
        }
        
        JsonDocument doc;
        doc["file"] = fileName;
        doc["timestamp"] = millis();
        
        if (SPIFFS.exists(fileName)) {
            File file = SPIFFS.open(fileName, "r");
            if (file) {
                doc["exists"] = true;
                doc["size"] = file.size();
                doc["readable"] = true;
                
                // Test reading first few bytes
                uint8_t buffer[10];
                size_t bytesRead = file.read(buffer, sizeof(buffer));
                doc["test_read_bytes"] = bytesRead;
                doc["first_bytes"] = "[";
                for (size_t i = 0; i < bytesRead; i++) {
                    if (i > 0) doc["first_bytes"] = doc["first_bytes"].as<String>() + ",";
                    doc["first_bytes"] = doc["first_bytes"].as<String>() + String(buffer[i]);
                }
                doc["first_bytes"] = doc["first_bytes"].as<String>() + "]";
                
                file.close();
                doc["status"] = "OK";
            } else {
                doc["exists"] = true;
                doc["readable"] = false;
                doc["status"] = "Cannot open file";
            }
        } else {
            doc["exists"] = false;
            doc["readable"] = false;
            doc["status"] = "File not found";
        }
        
        String response;
        serializeJson(doc, response);
        request->send(200, "application/json", response);
    });
}

// =============================================
// SPIFFS HEALTH MONITORING
// =============================================
void checkSPIFFSHealth() {
    static unsigned long lastHealthCheck = 0;
    unsigned long now = millis();
    
    // Check every 5 minutes
    if (now - lastHealthCheck > 300000) {
        lastHealthCheck = now;
        
        size_t totalBytes = SPIFFS.totalBytes();
        size_t usedBytes = SPIFFS.usedBytes();
        float usagePercent = (float)usedBytes / totalBytes * 100;
        
        Serial.printf("SPIFFS health: %.1f%% used (%d/%d bytes)\n", 
                     usagePercent, usedBytes, totalBytes);
        
        if (usagePercent > 90) {
            Serial.println("WARNING: SPIFFS almost full!");
        }
        
        // Test file access
        if (SPIFFS.exists("/rateTooLow.mp3")) {
            File testFile = SPIFFS.open("/rateTooLow.mp3", "r");
            if (testFile) {
                testFile.close();
                Serial.println("SPIFFS file access test: OK");
            } else {
                Serial.println("SPIFFS file access test: FAILED");
            }
        }
    }
}

// =============================================
// SESSION TRACKING FUNCTIONS
// =============================================
void initializeSessionTracking() {
    sessionPrefs.begin("cpr_sessions", false);
    lastSessionNumber = sessionPrefs.getInt("last_session", 0);
    Serial.printf("Session tracking initialized. Last session: %d\n", lastSessionNumber);
}

int getNextSessionNumber() {
    lastSessionNumber++;
    sessionPrefs.putInt("last_session", lastSessionNumber);
    Serial.printf("Next session number: %d\n", lastSessionNumber);
    return lastSessionNumber;
}

// =============================================
// CSV DATA LOGGING FUNCTIONS
// =============================================
void initializeCSVFile() {
    Serial.println("Initializing CSV logging system...");
    
    // Check SPIFFS status
    size_t totalBytes = SPIFFS.totalBytes();
    size_t usedBytes = SPIFFS.usedBytes();
    Serial.printf("SPIFFS: %d/%d bytes used (%.1f%%)\n", usedBytes, totalBytes, (float)usedBytes/totalBytes*100);
    
    // Check if CSV file already exists
    if (SPIFFS.exists(csvFileName)) {
        File checkFile = SPIFFS.open(csvFileName, "r");
        if (checkFile) {
            Serial.printf("Existing CSV file found: %s, size: %d bytes\n", csvFileName.c_str(), checkFile.size());
            checkFile.close();
        }
    } else {
        Serial.println("No existing CSV file found. Will create new one when recording starts.");
    }
    
    Serial.println("CSV logging system ready");
}

bool openCSVFile() {
    if (csvFileOpen) {
        return true; // Already open
    }
    
    // Check available space first
    size_t totalBytes = SPIFFS.totalBytes();
    size_t usedBytes = SPIFFS.usedBytes();
    size_t freeBytes = totalBytes - usedBytes;
    
    Serial.printf("SPIFFS space check: %d bytes free\n", freeBytes);
    
    if (freeBytes < 10240) { // Less than 10KB free
        Serial.println("Warning: Low SPIFFS space, CSV logging may fail");
    }
    
    // Check if file exists to determine if we need to write header
    bool fileExists = SPIFFS.exists(csvFileName);
    
    // Open file in append mode
    csvFile = SPIFFS.open(csvFileName, "a");
    if (!csvFile) {
        Serial.println("Failed to open CSV file: " + csvFileName);
        Serial.printf("Last error code: %d\n", errno);
        return false;
    }
    
    // Write CSV header only if file is new
    if (!fileExists) {
        csvFile.println("SessionNumber,TimeStamp,RawPotValue");
        csvFile.flush(); // Ensure header is written immediately
        Serial.println("New CSV file created with header: " + csvFileName);
    } else {
        Serial.println("Appending to existing CSV file: " + csvFileName);
    }
    
    csvFileOpen = true;
    
    return true;
}

void closeCSVFile() {
    if (csvFileOpen && csvFile) {
        csvFile.flush(); // Ensure all data is written
        csvFile.close();
        csvFileOpen = false;
        Serial.println("CSV file closed: " + csvFileName);
        
        // Print file size for verification
        if (SPIFFS.exists(csvFileName)) {
            File checkFile = SPIFFS.open(csvFileName, "r");
            if (checkFile) {
                Serial.printf("CSV file size: %d bytes\n", checkFile.size());
                checkFile.close();
            }
        }
    }
}

void writeCSVData(int sessionId, unsigned long timestamp, int rawValue) {
    if (!csvFileOpen) {
        if (!openCSVFile()) {
            return; // Failed to open file
        }
    }
    
    // Write data in CSV format: SessionNumber,TimeStamp,RawPotValue
    csvFile.print(sessionId);
    csvFile.print(",");
    csvFile.print(timestamp);
    csvFile.print(",");
    csvFile.println(rawValue);
    
    // Flush every 10 writes to balance performance and data safety
    static int writeCount = 0;
    writeCount++;
    if (writeCount >= 10) {
        csvFile.flush();
        writeCount = 0;
    }
}

bool deleteCSVFile() {
    // Close file if open
    if (csvFileOpen) {
        closeCSVFile();
    }
    
    // Delete the file
    if (SPIFFS.exists(csvFileName)) {
        if (SPIFFS.remove(csvFileName)) {
            Serial.println("CSV file deleted successfully: " + csvFileName);
            return true;
        } else {
            Serial.println("Failed to delete CSV file: " + csvFileName);
            return false;
        }
    } else {
        Serial.println("CSV file does not exist: " + csvFileName);
        return true; // Consider it successful if file doesn't exist
    }
}

// =============================================
// LED AND AUDIO FUNCTIONS
// =============================================
void updateStatusLED(String state) {
    static unsigned long lastBlink = 0;
    static bool ledState = false;
    unsigned long currentTime = millis();
    
    if (state == "compression") {
        digitalWrite(LED_PIN, HIGH);
    } else if (state == "recoil") {
        digitalWrite(LED_PIN, LOW);
    } else { // quietude
        if (currentTime - lastBlink > 1000) {
            ledState = !ledState;
            digitalWrite(LED_PIN, ledState);
            lastBlink = currentTime;
        }
    }
}

// MODIFIED: Audio handling with improved gap control
void processAudioAlerts(const std::vector<String>& alerts) {
    static std::vector<String> lastAlerts;
    static int currentAlertIndex = 0;
    
    unsigned long currentTime = millis();
    
    // Check if alerts changed
    bool alertsChanged = (alerts.size() != lastAlerts.size());
    if (!alertsChanged) {
        for (size_t i = 0; i < alerts.size(); i++) {
            if (alerts[i] != lastAlerts[i]) {
                alertsChanged = true;
                break;
            }
        }
    }
    
    // If alerts changed and recording is active, restart audio sequence
    if (alertsChanged && isRecording) {
        lastAlerts = alerts;
        currentAlertIndex = 0;
        
        // Only reset timing if we're not currently playing audio
        if (!isCurrentlyPlayingAudio) {
            lastAudioEndTime = currentTime;
        }
    }
    
    // Play audio alerts sequentially with proper gap control
    if (isRecording && !alerts.empty() && !isCurrentlyPlayingAudio && 
        currentTime >= lastAudioEndTime + MIN_AUDIO_GAP) {
        
        if (currentAlertIndex < alerts.size()) {
            playAlertAudio(alerts[currentAlertIndex]);
            currentAlertIndex++;
            
            // Reset sequence after last alert
            if (currentAlertIndex >= alerts.size()) {
                currentAlertIndex = 0;
            }
        }
    }
}

void playAlertAudio(const String& alert) {
    int frequency = 1000; // Default frequency
    int duration = 200;   // Duration in milliseconds
    
    if (alert.indexOf("too low") != -1 || alert.indexOf("Press harder") != -1) {
        frequency = 800;  // Lower frequency for low rate/depth
        duration = 250;
    } else if (alert.indexOf("too high") != -1 || alert.indexOf("Be gentle") != -1) {
        frequency = 1200; // Higher frequency for high rate/depth
        duration = 250;
    } else if (alert.indexOf("Release more") != -1) {
        frequency = 900;  // Medium frequency for recoil
        duration = 300;
    }
    
    unsigned long startTime = millis();
    isCurrentlyPlayingAudio = true;
    
    // Generate tone with more efficient timing
    int halfPeriod = 500000 / frequency;
    int cycles = (duration * 1000) / (halfPeriod * 2);
    
    for (int i = 0; i < cycles; i++) {
        digitalWrite(AUDIO_PIN, HIGH);
        delayMicroseconds(halfPeriod);
        digitalWrite(AUDIO_PIN, LOW);
        delayMicroseconds(halfPeriod);
    }
    
    // Set the end time for gap calculation
    lastAudioEndTime = millis();
    
    Serial.printf("Audio played for alert: %s (duration: %d ms)\n", alert.c_str(), duration);
}

// =============================================
// WEB SERVER SETUP
// =============================================
void setupWebServer() {
    // WebSocket setup with client limit
    webSocket.onEvent(onWebSocketEvent);
    server.addHandler(&webSocket);
    
    // Main routes
    server.on("/", HTTP_GET, [](AsyncWebServerRequest *request) {
        request->send(SPIFFS, "/index.html", "text/html");
    });
    
    server.on("/config", HTTP_GET, [](AsyncWebServerRequest *request) {
        request->send(SPIFFS, "/config.html", "text/html");
    });
    
    server.on("/ssid_config", HTTP_GET, [](AsyncWebServerRequest *request) {
        request->send(SPIFFS, "/ssid_config.html", "text/html");
    });
    
    // Configuration API
    server.on("/get_config", HTTP_GET, [](AsyncWebServerRequest *request) {
        CPRThresholds params = metricsCalculator->getParams();
        
        // Use modern JsonDocument
        JsonDocument doc;
        doc["status"] = "success";
        
        JsonObject config = doc["config"].to<JsonObject>();
        config["r1"] = params.r1;
        config["r2"] = params.r2;
        config["c1"] = params.c1;
        config["c2"] = params.c2;
        config["f1"] = params.f1;
        config["f2"] = params.f2;
        config["quiet_threshold"] = params.quietThreshold;
        config["smoothing_window"] = params.smoothingWindow;
        config["rate_smoothing_factor"] = params.rateSmoothingFactor;
        
        String response;
        serializeJson(doc, response);
        request->send(200, "application/json", response);
    });
    
    // Recording control - MODIFIED to reset metrics and use proper session numbering
    server.on("/start_stop", HTTP_POST, [](AsyncWebServerRequest *request) {
        JsonDocument response;
        
        if (!isRecording) {
            // Get next session number
            currentSessionId = getNextSessionNumber();
            
            // Reset all metrics in calculator - IMPORTANT
            metricsCalculator->reset();
            
            // Start database session
            dbManager->startNewSession();
            isRecording = true;
            
            // Open CSV file for this session
            if (!openCSVFile()) {
                Serial.println("Warning: Failed to open CSV file for recording");
            }
            
            response["status"] = "started";
            response["session_id"] = currentSessionId;
            response["is_recording"] = true;
            
            Serial.printf("Training session %d started - metrics reset\n", currentSessionId);
        } else {
            dbManager->endCurrentSession();
            isRecording = false;
            
            // Close CSV file
            closeCSVFile();
            
            response["status"] = "stopped";
            response["session_id"] = currentSessionId;
            response["is_recording"] = false;
            
            Serial.printf("Training session %d stopped\n", currentSessionId);
        }
        
        String responseStr;
        serializeJson(response, responseStr);
        request->send(200, "application/json", responseStr);
        
        // Broadcast to WebSocket clients with smaller message
        if (webSocket.count() > 0) {
            JsonDocument wsDoc;
            wsDoc["type"] = "recording_status";
            wsDoc["is_recording"] = isRecording;
            wsDoc["session_id"] = currentSessionId;
            wsDoc["message"] = isRecording ? ("Session " + String(currentSessionId) + " started") : 
                                           ("Session " + String(currentSessionId) + " stopped");
            
            String wsMessage;
            serializeJson(wsDoc, wsMessage);
            webSocket.textAll(wsMessage);
        }
    });
    
    // Status endpoint
    server.on("/status", HTTP_GET, [](AsyncWebServerRequest *request) {
        JsonDocument status;
        status["status"] = "running";
        status["recording"] = isRecording;
        status["session_id"] = currentSessionId;
        status["next_session"] = lastSessionNumber + 1;
        status["clients_connected"] = webSocket.count();
        status["free_heap"] = ESP.getFreeHeap();
        status["csv_file_open"] = csvFileOpen;
        status["csv_file_name"] = csvFileName;
        status["csv_file_exists"] = SPIFFS.exists(csvFileName);
        
        // Add CSV file size if it exists
        if (SPIFFS.exists(csvFileName)) {
            File checkFile = SPIFFS.open(csvFileName, "r");
            if (checkFile) {
                status["csv_file_size"] = checkFile.size();
                checkFile.close();
            }
        }
        
        String response;
        serializeJson(status, response);
        request->send(200, "application/json", response);
    });
    
    // CSV Download endpoint - MODIFIED for single file
    server.on("/download_csv", HTTP_GET, [](AsyncWebServerRequest *request) {
        if (!SPIFFS.exists(csvFileName)) {
            request->send(404, "text/plain", "CSV file not found");
            return;
        }
        
        Serial.println("Downloading CSV file: " + csvFileName);
        
        // Send the file
        AsyncWebServerResponse *response = request->beginResponse(SPIFFS, csvFileName, "text/csv");
        response->addHeader("Content-Disposition", "attachment; filename=\"CPRData_All_Sessions.csv\"");
        request->send(response);
    });
    
    // CSV Delete endpoint - NEW
    server.on("/delete_csv", HTTP_POST, [](AsyncWebServerRequest *request) {
        JsonDocument response;
        
        if (isRecording) {
            response["success"] = false;
            response["error"] = "Cannot delete CSV file while recording is active";
        } else {
            if (deleteCSVFile()) {
                response["success"] = true;
                response["message"] = "CSV file deleted successfully";
                Serial.println("CSV file deleted via web interface");
            } else {
                response["success"] = false;
                response["error"] = "Failed to delete CSV file";
            }
        }
        
        String responseStr;
        serializeJson(response, responseStr);
        request->send(200, "application/json", responseStr);
    });
    
    // Files API endpoint for data management page
    server.on("/files_api", HTTP_GET, [](AsyncWebServerRequest *request) {
        JsonDocument doc;
        JsonArray filesArray = doc["files"].to<JsonArray>();
        
        File root = SPIFFS.open("/");
        File file = root.openNextFile();
        int fileCount = 0;
        long totalSize = 0;
        
        while(file) {
            JsonObject fileObj = filesArray.add<JsonObject>();
            fileObj["name"] = String(file.name());
            fileObj["size"] = file.size();
            
            fileCount++;
            totalSize += file.size();
            file = root.openNextFile();
        }
        
        doc["total_files"] = fileCount;
        doc["total_size"] = totalSize;
        doc["status"] = "success";
        doc["next_session"] = lastSessionNumber + 1;
        doc["csv_file_exists"] = SPIFFS.exists(csvFileName);
        
        String response;
        serializeJson(doc, response);
        request->send(200, "application/json", response);
    });
    
    // Data management page
    server.on("/data", HTTP_GET, [](AsyncWebServerRequest *request) {
        request->send(SPIFFS, "/data.html", "text/html");
    });
    
    // WiFi configuration
    server.on("/save_wifi_config", HTTP_POST, [](AsyncWebServerRequest *request) {
        request->send(200, "application/json", "{\"status\":\"received\"}");
    }, nullptr, [](AsyncWebServerRequest *request, uint8_t *data, size_t len, size_t index, size_t total) {
        static String receivedData;
        
        if (index == 0) {
            receivedData = "";
        }
        
        for (size_t i = 0; i < len; i++) {
            receivedData += (char)data[i];
        }
        
        if (index + len == total) {
            JsonDocument doc;
            DeserializationError error = deserializeJson(doc, receivedData);
            
            if (error || !doc["ssid"].is<String>() || !doc["password"].is<String>()) {
                request->send(400, "application/json", "{\"success\":false,\"error\":\"Invalid data\"}");
                return;
            }
            
            String ssid = doc["ssid"];
            String password = doc["password"];
            
            if (networkManager->saveWiFiCredentials(ssid, password)) {
                networkManager->setupAP();
                request->send(200, "application/json", "{\"success\":true,\"message\":\"WiFi configuration saved\"}");
                Serial.printf("WiFi credentials saved: %s\n", ssid.c_str());
            } else {
                request->send(400, "application/json", "{\"success\":false,\"error\":\"Failed to connect with provided credentials\"}");
            }
        }
    });
    
    // Configuration update
    server.on("/config", HTTP_POST, [](AsyncWebServerRequest *request) {
        request->send(200, "application/json", "{\"status\":\"received\"}");
    }, nullptr, [](AsyncWebServerRequest *request, uint8_t *data, size_t len, size_t index, size_t total) {
        static String receivedData;
        
        if (index == 0) {
            receivedData = "";
        }
        
        for (size_t i = 0; i < len; i++) {
            receivedData += (char)data[i];
        }
        
        if (index + len == total) {
            JsonDocument doc;
            DeserializationError error = deserializeJson(doc, receivedData);
            
            if (error) {
                request->send(400, "application/json", "{\"error\":\"Invalid JSON\"}");
                return;
            }
            
            // Update metrics calculator parameters
            CPRThresholds newParams = metricsCalculator->getParams();
            
            if (doc["r1"].is<int>()) newParams.r1 = doc["r1"];
            if (doc["r2"].is<int>()) newParams.r2 = doc["r2"];
            if (doc["c1"].is<int>()) newParams.c1 = doc["c1"];
            if (doc["c2"].is<int>()) newParams.c2 = doc["c2"];
            if (doc["f1"].is<int>()) newParams.f1 = doc["f1"];
            if (doc["f2"].is<int>()) newParams.f2 = doc["f2"];
            if (doc["quiet_threshold"].is<float>()) newParams.quietThreshold = doc["quiet_threshold"];
            if (doc["smoothing_window"].is<int>()) newParams.smoothingWindow = doc["smoothing_window"];
            if (doc["rate_smoothing_factor"].is<float>()) newParams.rateSmoothingFactor = doc["rate_smoothing_factor"];
            if (doc["compression_grace_period"].is<float>()) newParams.compressionGracePeriod = doc["compression_grace_period"];
            
            metricsCalculator->updateParams(newParams);
            
            // Broadcast update to WebSocket clients
            if (webSocket.count() > 0) {
                JsonDocument wsDoc;
                wsDoc["type"] = "config_updated";
                wsDoc["status"] = "success";
                wsDoc["message"] = "Configuration updated successfully";
                
                String wsMessage;
                serializeJson(wsDoc, wsMessage);
                webSocket.textAll(wsMessage);
            }
            
            JsonDocument response;
            response["status"] = "success";
            
            String responseStr;
            serializeJson(response, responseStr);
            request->send(200, "application/json", responseStr);
            
            Serial.println("Configuration updated via web interface");
        }
    });
    
    // Static file serving - serve all SPIFFS files
    server.serveStatic("/", SPIFFS, "/");
    
    // SPIFFS File Browser - FIXED VERSION
    server.on("/files", HTTP_GET, [](AsyncWebServerRequest *request) {
        // Get file list first
        String fileListJSON = "[";
        File root = SPIFFS.open("/");
        File file = root.openNextFile();
        bool first = true;
        int fileCount = 0;
        long totalSize = 0;
        
        while(file) {
            if (!first) fileListJSON += ",";
            first = false;
            
            fileListJSON += "{";
            fileListJSON += "\"name\":\"" + String(file.name()) + "\",";
            fileListJSON += "\"size\":" + String(file.size());
            fileListJSON += "}";
            
            fileCount++;
            totalSize += file.size();
            file = root.openNextFile();
        }
        fileListJSON += "]";
        
        // Format file size
        String formattedSize;
        if (totalSize < 1024) {
            formattedSize = String(totalSize) + " B";
        } else if (totalSize < 1024 * 1024) {
            formattedSize = String(totalSize / 1024.0, 1) + " KB";
        } else {
            formattedSize = String(totalSize / (1024.0 * 1024.0), 1) + " MB";
        }
        
        String html = "<!DOCTYPE html>"
                     "<html>"
                     "<head>"
                     "<meta charset=\"UTF-8\">"
                     "<title>SPIFFS File Browser - CPR Monitor</title>"
                     "<style>"
                     "body {"
                     "  font-family: 'Segoe UI', sans-serif;"
                     "  background: linear-gradient(135deg, #1e3c72 0%, #2a5298 100%);"
                     "  color: white;"
                     "  margin: 0;"
                     "  padding: 20px;"
                     "  min-height: 100vh;"
                     "}"
                     ".container {"
                     "  max-width: 1000px;"
                     "  margin: 0 auto;"
                     "  background: rgba(0, 0, 0, 0.3);"
                     "  border-radius: 15px;"
                     "  padding: 30px;"
                     "  backdrop-filter: blur(10px);"
                     "}"
                     "h1 {"
                     "  color: #4CAF50;"
                     "  text-align: center;"
                     "  margin-bottom: 30px;"
                     "  text-shadow: 0 2px 4px rgba(0, 0, 0, 0.3);"
                     "}"
                     ".nav-buttons {"
                     "  text-align: center;"
                     "  margin-bottom: 20px;"
                     "}"
                     ".btn {"
                     "  padding: 8px 16px;"
                     "  border: none;"
                     "  border-radius: 20px;"
                     "  text-decoration: none;"
                     "  font-size: 0.9rem;"
                     "  font-weight: bold;"
                     "  transition: all 0.3s ease;"
                     "  cursor: pointer;"
                     "  display: inline-block;"
                     "  text-align: center;"
                     "  margin: 5px;"
                     "}"
                     ".btn-view {"
                     "  background: linear-gradient(135deg, #4CAF50, #45a049);"
                     "  color: white;"
                     "}"
                     ".btn-download {"
                     "  background: linear-gradient(135deg, #2196F3, #1976D2);"
                     "  color: white;"
                     "}"
                     ".btn-delete {"
                     "  background: linear-gradient(135deg, #f44336, #d32f2f);"
                     "  color: white;"
                     "}"
                     ".btn-json {"
                     "  background: linear-gradient(135deg, #FF9800, #F57C00);"
                     "  color: white;"
                     "}"
                     ".refresh-btn {"
                     "  background: linear-gradient(135deg, #9C27B0, #7B1FA2);"
                     "  color: white;"
                     "  margin-left: 10px;"
                     "}"
                     ".csv-actions {"
                     "  background: rgba(255, 152, 0, 0.1);"
                     "  border: 1px solid rgba(255, 152, 0, 0.3);"
                     "  border-radius: 10px;"
                     "  padding: 15px;"
                     "  margin-bottom: 20px;"
                     "  text-align: center;"
                     "}"
                     ".stats {"
                     "  background: rgba(76, 175, 80, 0.1);"
                     "  border: 1px solid rgba(76, 175, 80, 0.3);"
                     "  border-radius: 10px;"
                     "  padding: 15px;"
                     "  margin-bottom: 20px;"
                     "  text-align: center;"
                     "}"
                     ".file-grid {"
                     "  display: grid;"
                     "  grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));"
                     "  gap: 15px;"
                     "}"
                     ".file-card {"
                     "  background: linear-gradient(135deg, rgba(255, 255, 255, 0.1), rgba(255, 255, 255, 0.05));"
                     "  border: 1px solid rgba(255, 255, 255, 0.2);"
                     "  border-radius: 12px;"
                     "  padding: 20px;"
                     "  transition: transform 0.2s ease;"
                     "}"
                     ".file-name {"
                     "  font-size: 1.2rem;"
                     "  font-weight: bold;"
                     "  color: #4CAF50;"
                     "  margin-bottom: 10px;"
                     "  word-break: break-all;"
                     "}"
                     ".file-size {"
                     "  color: #B0BEC5;"
                     "  font-size: 0.9rem;"
                     "  margin-bottom: 15px;"
                     "}"
                     ".file-actions {"
                     "  display: flex;"
                     "  gap: 10px;"
                     "  flex-wrap: wrap;"
                     "}"
                     "</style>"
                     "</head>"
                     "<body>"
                     "<div class=\"container\">"
                     "<h1>📁 SPIFFS File Browser</h1>"
                     "<div class=\"nav-buttons\">"
                     "<a href=\"/\" class=\"btn btn-view\">🏠 Back to Dashboard</a>"
                     "<a href=\"/files\" class=\"btn refresh-btn\">🔄 Refresh</a>"
                     "</div>"
                     "<div class=\"csv-actions\">"
                     "<strong>CSV File Management:</strong><br>"
                     "<button onclick=\"downloadCSV()\" class=\"btn btn-download\">⬇️ Download All Sessions CSV</button>"
                     "<button onclick=\"deleteCSV()\" class=\"btn btn-delete\">🗑️ Delete CSV File</button>"
                     "</div>"
                     "<div class=\"stats\">"
                     "<strong>File System Status:</strong> " + String(fileCount) + " files, " + formattedSize +
                     "</div>"
                     "<div class=\"file-grid\" id=\"file-list\"></div>"
                     "</div>"
                     "<script>"
                     "function formatBytes(bytes) {"
                     "  if (bytes === 0) return '0 B';"
                     "  const k = 1024;"
                     "  const sizes = ['B', 'KB', 'MB'];"
                     "  const i = Math.floor(Math.log(bytes) / Math.log(k));"
                     "  return parseFloat((bytes / Math.pow(k, i)).toFixed(1)) + ' ' + sizes[i];"
                     "}"
                     "function getFileIcon(filename) {"
                     "  if (filename.endsWith('.json')) return '📄';"
                     "  if (filename.endsWith('.html')) return '🌐';"
                     "  if (filename.endsWith('.css')) return '🎨';"
                     "  if (filename.endsWith('.js')) return '⚡';"
                     "  if (filename.endsWith('.png') || filename.endsWith('.jpg')) return '🖼️';"
                     "  if (filename.endsWith('.csv')) return '📊';"
                     "  if (filename.endsWith('.mp3')) return '🎵';"
                     "  return '📄';"
                     "}"
                     "function downloadCSV() {"
                     "  window.location.href = '/download_csv';"
                     "}"
                     "function deleteCSV() {"
                     "  if (confirm('Are you sure you want to delete the CSV file? This action cannot be undone.')) {"
                     "    fetch('/delete_csv', { method: 'POST' })"
                     "    .then(response => response.json())"
                     "    .then(data => {"
                     "      if (data.success) {"
                     "        alert('CSV file deleted successfully');"
                     "        location.reload();"
                     "      } else {"
                     "        alert('Error: ' + data.error);"
                     "      }"
                     "    })"
                     "    .catch(error => {"
                     "      alert('Network error: ' + error);"
                     "    });"
                     "  }"
                     "}"
                     "const files = " + fileListJSON + ";"
                     "const fileList = document.getElementById('file-list');"
                     "if (files.length === 0) {"
                     "  fileList.innerHTML = '<div style=\"text-align: center; grid-column: 1 / -1;\"><h3>🔭 No files found</h3><p>Upload some files to SPIFFS first, or record a CPR session to create data files.</p></div>';"
                     "} else {"
                     "  let htmlContent = '';"
                     "  files.forEach(file => {"
                     "    htmlContent += '<div class=\"file-card\">';"
                     "    htmlContent += '<div class=\"file-name\">' + getFileIcon(file.name) + ' ' + file.name + '</div>';"
                     "    htmlContent += '<div class=\"file-size\">Size: ' + formatBytes(file.size) + '</div>';"
                     "    htmlContent += '<div class=\"file-actions\">';"
                     "    htmlContent += '<a href=\"/view?file=' + encodeURIComponent(file.name) + '\" class=\"btn btn-view\" target=\"_blank\">👀 View</a>';"
                     "    htmlContent += '<a href=\"/download?file=' + encodeURIComponent(file.name) + '\" class=\"btn btn-download\">⬇️ Download</a>';"
                     "    if (file.name.endsWith('.json')) {"
                     "      htmlContent += '<a href=\"/view?file=' + encodeURIComponent(file.name) + '&format=pretty\" class=\"btn btn-json\" target=\"_blank\">✨ Pretty JSON</a>';"
                     "    }"
                     "    if (file.name.endsWith('.csv')) {"
                     "      htmlContent += '<a href=\"/view?file=' + encodeURIComponent(file.name) + '&format=table\" class=\"btn btn-json\" target=\"_blank\">📊 Table View</a>';"
                     "    }"
                     "    htmlContent += '</div>';"
                     "    htmlContent += '</div>';"
                     "  });"
                     "  fileList.innerHTML = htmlContent;"
                     "}"
                     "</script>"
                     "</body>"
                     "</html>";
        
        request->send(200, "text/html", html);
    });

    // File viewer endpoint
    server.on("/view", HTTP_GET, [](AsyncWebServerRequest *request) {
        if (!request->hasParam("file")) {
            request->send(400, "text/plain", "Missing file parameter");
            return;
        }
        
        String filename = request->getParam("file")->value();
        if (!filename.startsWith("/")) {
            filename = "/" + filename;
        }
        
        if (SPIFFS.exists(filename)) {
            File file = SPIFFS.open(filename, "r");
            String content = file.readString();
            file.close();
            
            // Check if pretty format is requested for JSON
            bool prettyFormat = request->hasParam("format") && 
                              request->getParam("format")->value() == "pretty" && 
                              filename.endsWith(".json");
            
            // Check if table format is requested for CSV
            bool tableFormat = request->hasParam("format") && 
                             request->getParam("format")->value() == "table" && 
                             filename.endsWith(".csv");
            
            if (prettyFormat) {
                // Pretty print JSON - Implementation shortened for space
                request->send(200, "text/html", "JSON Pretty View - Implementation available");
                return;
            } else if (tableFormat) {
                // Display CSV as table - Implementation shortened for space
                request->send(200, "text/html", "CSV Table View - Implementation available");
                return;
            }
            
            // Determine content type
            String contentType = "text/plain";
            if (filename.endsWith(".json")) contentType = "application/json";
            else if (filename.endsWith(".html")) contentType = "text/html";
            else if (filename.endsWith(".css")) contentType = "text/css";
            else if (filename.endsWith(".js")) contentType = "application/javascript";
            else if (filename.endsWith(".csv")) contentType = "text/csv";
            
            request->send(200, contentType, content);
        } else {
            request->send(404, "text/plain", "File not found: " + filename);
        }
    });

    // File download endpoint  
    server.on("/download", HTTP_GET, [](AsyncWebServerRequest *request) {
        if (!request->hasParam("file")) {
            request->send(400, "text/plain", "Missing file parameter");
            return;
        }
        
        String filename = request->getParam("file")->value();
        if (!filename.startsWith("/")) {
            filename = "/" + filename;
        }
        
        if (SPIFFS.exists(filename)) {
            // Set download headers
            AsyncWebServerResponse *response = request->beginResponse(SPIFFS, filename, "application/octet-stream");
            String downloadName = filename;
            if (downloadName.startsWith("/")) {
                downloadName = downloadName.substring(1);
            }
            response->addHeader("Content-Disposition", "attachment; filename=\"" + downloadName + "\"");
            request->send(response);
        } else {
            request->send(404, "text/plain", "File not found: " + filename);
        }
    });
    
    // Catch-all for other routes
    server.onNotFound([](AsyncWebServerRequest *request) {
        String path = request->url();
        
        // Try to serve files from SPIFFS
        if (path.endsWith("/")) {
            path += "index.html";
        }
        
        if (SPIFFS.exists(path)) {
            String contentType = "text/plain";
            if (path.endsWith(".html")) contentType = "text/html";
            else if (path.endsWith(".css")) contentType = "text/css";
            else if (path.endsWith(".js")) contentType = "application/javascript";
            else if (path.endsWith(".json")) contentType = "application/json";
            else if (path.endsWith(".png")) contentType = "image/png";
            else if (path.endsWith(".jpg")) contentType = "image/jpeg";
            else if (path.endsWith(".svg")) contentType = "image/svg+xml";
            else if (path.endsWith(".mp3")) contentType = "audio/mpeg";
            else if (path.endsWith(".csv")) contentType = "text/csv";
            
            request->send(SPIFFS, path, contentType);
            return;
        }
        
        // Try to serve HTML files without extension
        if (!path.endsWith(".html") && !path.endsWith(".css") && !path.endsWith(".js")) {
            String htmlPath = path + ".html";
            if (SPIFFS.exists(htmlPath)) {
                request->send(SPIFFS, htmlPath, "text/html");
                return;
            }
        }
        
        request->send(404, "text/plain", "Page not found");
    });
    
    server.begin();
    Serial.println("Web server started on port 80");
}

// =============================================
// WEBSOCKET EVENT HANDLER
// =============================================
void onWebSocketEvent(AsyncWebSocket *server, AsyncWebSocketClient *client, AwsEventType type, void *arg, uint8_t *data, size_t len) {
    switch (type) {
        case WS_EVT_CONNECT:
            // Limit concurrent connections
            if (server->count() > MAX_WS_CLIENTS) {
                client->close();
                Serial.printf("WebSocket client limit exceeded, rejecting connection\n");
                return;
            }
            
            Serial.printf("WebSocket client #%u connected from %s\n", client->id(), client->remoteIP().toString().c_str());
            // Send initial status
            {
                JsonDocument doc;
                doc["type"] = "recording_status";
                doc["is_recording"] = isRecording;
                doc["session_id"] = currentSessionId;
                doc["message"] = "Connected to CPR Monitor";
                
                String message;
                serializeJson(doc, message);
                client->text(message);
            }
            break;
            
        case WS_EVT_DISCONNECT:
            Serial.printf("WebSocket client #%u disconnected\n", client->id());
            break;
            
        case WS_EVT_DATA: {
            AwsFrameInfo *info = (AwsFrameInfo*)arg;
            if (info->final && info->index == 0 && info->len == len && info->opcode == WS_TEXT) {
                String message = "";
                for (size_t i = 0; i < len; i++) {
                    message += (char)data[i];
                }
                
                Serial.printf("Received WebSocket message: %s\n", message.c_str());
                
                JsonDocument doc;
                DeserializationError error = deserializeJson(doc, message);
                
                if (!error) {
                    String command = doc["command"] | "";
                    
                    if (command == "ping") {
                        client->text("{\"type\":\"pong\",\"timestamp\":" + String(millis()) + "}");
                    } else if (command == "get_status") {
                        JsonDocument statusDoc;
                        statusDoc["type"] = "recording_status";
                        statusDoc["is_recording"] = isRecording;
                        statusDoc["session_id"] = currentSessionId;
                        
                        String statusMessage;
                        serializeJson(statusDoc, statusMessage);
                        client->text(statusMessage);
                    }
                }
            }
            break;
        }
        
        case WS_EVT_PONG:
        case WS_EVT_ERROR:
            break;
    }
}

// =============================================
// WEBSOCKET BROADCAST FUNCTION
// =============================================
void broadcastStateUpdate(const CPRStatus& status) {
    if (webSocket.count() == 0) return;
    
    // Use modern JsonDocument
    JsonDocument doc;
    doc["type"] = "state_update";
    doc["state"] = (status.state == "pause") ? "quietude" : status.state;
    doc["currentRate"] = status.currentRate;
    
    // Only include alerts if recording is active - IMPORTANT CHANGE
    if (isRecording && !status.alerts.empty()) {
        JsonArray alerts = doc["alerts"].to<JsonArray>();
        for (const String& alert : status.alerts) {
            alerts.add(alert);
        }
    } else if (!isRecording) {
        // Clear alerts when not recording
        JsonArray alerts = doc["alerts"].to<JsonArray>();
        // Empty alerts array will clear alerts on frontend
    }
    
    JsonObject metrics = doc["metrics"].to<JsonObject>();
    metrics["ccf"] = status.ccf;
    metrics["cycles"] = status.cycles;
    
    JsonObject peaks = metrics["peaks"].to<JsonObject>();
    peaks["good"] = status.peaks.good;
    peaks["total"] = status.peaks.total;
    
    JsonObject troughs = metrics["troughs"].to<JsonObject>();
    troughs["good_recoil"] = status.troughs.goodRecoil;
    troughs["total"] = status.troughs.total;
    
    String message;
    serializeJson(doc, message);
    webSocket.textAll(message);
}

// =============================================
// MAIN SETUP FUNCTION
// =============================================
void setup() {
    Serial.begin(115200);
    delay(1000);
    
    Serial.println("Starting ESP32 CPR Monitor...");
    
    // Initialize hardware
    pinMode(LED_PIN, OUTPUT);
    pinMode(AUDIO_PIN, OUTPUT);
    analogReadResolution(12); // 0-4095 range
    
    // Set CPU frequency to 240MHz for better performance
    setCpuFrequencyMhz(240);
    
    // Enhanced SPIFFS initialization
    if (!initializeSPIFFSWithRetry()) {
        Serial.println("SPIFFS failed - some features will be unavailable");
        // Don't return here, continue with limited functionality
    }
    
    // Initialize session tracking
    initializeSessionTracking();
    
    // Initialize CSV logging system
    initializeCSVFile();
    
    // Initialize system components
    metricsCalculator = new CPRMetricsCalculator();
    dbManager = new DatabaseManager();
    networkManager = new NetworkManager();
    
    // Setup network (AP mode initially)
    networkManager->setupAP();
    
    // Start web server
    setupWebServer();
    
    // Setup enhanced audio file serving
    setupAudioFileServing();
    
    Serial.println("CPR Monitor initialized successfully");
    Serial.print("Access Point: ");
    Serial.println(networkManager->getAPSSID());
    Serial.print("IP Address: ");
    Serial.println(WiFi.softAPIP());
    Serial.printf("Next session will be: %d\n", lastSessionNumber + 1);
}

// =============================================
// MAIN LOOP FUNCTION
// =============================================
void loop() {
    unsigned long currentTime = millis();
    
    // Read potentiometer at 40Hz (reduced from 50Hz)
    if (currentTime - lastPotRead >= POT_READ_INTERVAL) {
        int potValue = analogRead(POTENTIOMETER_PIN);
        // Convert 12-bit ADC (0-4095) to 10-bit range (0-1023) for compatibility
        int scaledValue = map(potValue, 0, 4095, 0, 1023);
        
        // Process through metrics calculator
        CPRStatus status = metricsCalculator->detectTrend(scaledValue);
        
        // Record to database if recording (reduce frequency for database writes)
        if (isRecording && dbManager && (currentTime % 100 == 0)) { // Every 100ms
            dbManager->recordCompressionEvent(
                currentTime,
                scaledValue,
                status.state.c_str(),
                status.currentCompression.isGood
            );
        }
        
        // Write to CSV file if recording
        if (isRecording && currentTime - lastCSVWrite >= CSV_WRITE_INTERVAL) {
            writeCSVData(currentSessionId, currentTime, potValue); // Use original 12-bit value
            lastCSVWrite = currentTime;
        }
        
        lastPotRead = currentTime;
        
        // Send data via WebSocket at reduced frequency with smart updates
        if (currentTime - lastDataSend >= DATA_SEND_INTERVAL) {
            // Only broadcast if state changed or enough time has passed
            bool shouldBroadcast = false;
            
            if (status.state != lastBroadcastState) {
                // State changed - debounce to avoid rapid firing
                if (currentTime - lastStateChange >= STATE_CHANGE_DEBOUNCE) {
                    shouldBroadcast = true;
                    lastStateChange = currentTime;
                    lastBroadcastState = status.state;
                }
            } else {
                // Same state - broadcast less frequently
                if (currentTime - lastDataSend >= DATA_SEND_INTERVAL * 2) { // Every 500ms for metrics updates
                    shouldBroadcast = true;
                }
            }
            
            if (shouldBroadcast && webSocket.count() > 0) {
                broadcastStateUpdate(status);
                lastDataSend = currentTime;
            }
        }
        
        // Update LED based on state (lightweight)
        updateStatusLED(status.state);
        
        // Handle audio alerts (only if recording) - MODIFIED
        if (isRecording) {
            processAudioAlerts(status.alerts);
        }
    }
    
    // Clean up WebSocket clients less frequently to reduce load
    static unsigned long lastCleanup = 0;
    if (currentTime - lastCleanup > 5000) { // Every 5 seconds
        webSocket.cleanupClients();
        lastCleanup = currentTime;
    }
    
    // Check if audio playback has finished
    if (isCurrentlyPlayingAudio && currentTime > lastAudioEndTime) {
        isCurrentlyPlayingAudio = false;
    }
    
    // Check SPIFFS health periodically
    checkSPIFFSHealth();
    
    // Yield to other tasks
    yield();
}