import ballerina/http;
import ballerina/io;
import ballerina/task;
import ballerina/os;   // [RENDER] necessario per leggere la variabile PORT

import ballerinax/mongodb;

// --- Tipo per il payload (solo città) ---
type MeteoRequest record {|
    string city;
|};

// --- Intervallo di default: 1 ora (3600 secondi) ---
final decimal defaultInterval = 3600.0;

// --- Stato globale ---
map<task:JobId> activeJobs = {};
map<MeteoJob> allJobs = {};
http:Client geocodingClient = check new ("https://geocoding-api.open-meteo.com");

// --- Classe del Job ---
class MeteoJob {
    *task:Job;
    http:Client meteoClient;
    mongodb:Client mongoClient_atlas;
    mongodb:Client mongoClient_local;
    string lat;
    string lon;
    string cityName;
    boolean isRunning;

    // Parametri fissi: tutte le grandezze fisiche principali
    final string[] parametriScelti = [
        "temperature_2m",
        "relative_humidity_2m",
        "surface_pressure",
        "wind_speed_10m",
        "wind_direction_10m",
        "weather_code",
        "cloud_cover",
        "precipitation"
    ];

    isolated function init(string city, string lat, string lon) returns error? {
        self.cityName = city;
        self.lat = lat;
        self.lon = lon;
        self.meteoClient = check new ("https://api.open-meteo.com");
        self.isRunning = false;

        // [RENDER] MongoDB Atlas: funziona sia in locale che su Render
        // (su Render assicurati di aver whitelistato 0.0.0.0/0 in Atlas)
        self.mongoClient_atlas = check new ({
            connection: "mongodb+srv://massimo:massimogaia@cluster0.pykspvk.mongodb.net/"
        });

        // [LOCALE] MongoDB locale: NON funziona su Render (localhost non esiste nel container)
        // Su Render questo client fallirà la connessione: commentalo o rimuovilo prima del deploy.
        self.mongoClient_local = check new ({
            connection: {
                serverAddress: { host: "localhost", port: 27017 },
                auth: <mongodb:ScramSha256AuthCredential>{
                    username: "marco",
                    password: "massimogaia",
                    database: "admin"
                }
            }
        });
    }

    public function execute() {
        string currentParams = string:'join(",", ...self.parametriScelti);
        string path = string `/v1/forecast?latitude=${self.lat}&longitude=${self.lon}&current=${currentParams}`;

        json|error response = self.meteoClient->get(path);
        if response is json {
            json|error current = response.current;
            if current is json {
                map<json> currentMap = <map<json>>current;
                map<json> documento = {
                    "city": self.cityName,
                    "timestamp": currentMap["time"].toString(),
                    "dati": currentMap
                };

                io:println("\n--- Lettura Meteo per ", self.cityName, " ---");

                mongodb:Database|error meteoDb = self.mongoClient_atlas->getDatabase("meteo_db");
                if meteoDb is error { io:println("Errore getDatabase: ", meteoDb.message()); return; }

                mongodb:Collection|error meteoCollection = meteoDb->getCollection("letture_meteo");
                if meteoCollection is error { io:println("Errore getCollection: ", meteoCollection.message()); return; }

                error? insertResult = meteoCollection->insertOne(documento);
                if insertResult is error { io:println("Errore insertOne: ", insertResult.message()); return; }

                io:println("Dati salvati su MongoDB per ", self.cityName);
            }
        } else {
            io:println("Errore API meteo: ", response.message());
        }
    }
}

// [RENDER] La porta viene letta da os:getEnv("PORT", "8080"):
// - su Render la variabile PORT è impostata automaticamente → usa quella
// - in locale non esiste → fallback su 8080
// [LOCALE] In locale puoi anche scrivere direttamente new http:Listener(8080)
//          per testare senza variabili d'ambiente, ma la versione con os:getEnv
//          funziona in entrambi i casi.
int port = check int:fromString(os:getEnv("PORT") == "" ? "8080" : os:getEnv("PORT"));

// --- Servizio HTTP ---
service /meteo on new http:Listener(port) {

    // 1. POST /meteo/avvia
    resource function post avvia(@http:Payload MeteoRequest request) returns json|error {
        if activeJobs.hasKey(request.city) {
            task:JobId existingId = activeJobs.get(request.city);
            check task:unscheduleJob(existingId);
            io:println("Job precedente per ", request.city, " fermato.");
        }

        string geocodePath = string `/v1/search?name=${request.city}&count=1`;
        json geocodeResponse = check geocodingClient->get(geocodePath);

        json|error resultsJson = geocodeResponse.results;
        if resultsJson is error {
            return error("Errore nella risposta di geocoding.");
        }
        if resultsJson is () || resultsJson !is json[] || resultsJson.length() == 0 {
            return error("Città non trovata: " + request.city);
        }

        json[] resultsArray = <json[]>resultsJson;
        map<json> location = <map<json>>resultsArray[0];

        json|error latJson = location.latitude;
        json|error lonJson = location.longitude;

        if latJson is error || lonJson is error {
            return error("Coordinate non trovate per " + request.city);
        }

        string lat = latJson.toString();
        string lon = lonJson.toString();

        io:println("Coordinate trovate per ", request.city, ": ", lat, ", ", lon);

        // Crea il job con intervallo di default (1 ora)
        MeteoJob newJob = check new (request.city, lat, lon);
        newJob.isRunning = true;

        task:JobId jobId = check task:scheduleJobRecurByFrequency(newJob, defaultInterval);

        activeJobs[request.city] = jobId;
        allJobs[request.city] = newJob;

        return {
            "status": "success",
            "message": "Job avviato per " + request.city,
            "interval": defaultInterval,
            "note": "Tutte le grandezze fisiche principali sono monitorate automaticamente ogni ora"
        };
    }

    // 2. POST /meteo/stop/{city}
    resource function post stop/[string city]() returns json|error {
        if activeJobs.hasKey(city) {
            task:JobId jobId = activeJobs.get(city);
            check task:unscheduleJob(jobId);
            _ = activeJobs.remove(city);

            if allJobs.hasKey(city) {
                MeteoJob job = allJobs.get(city);
                job.isRunning = false;
            }

            return {
                "status": "success",
                "message": "Job fermato per " + city
            };
        }
        return {
            "status": "idle",
            "message": "Nessun job attivo per " + city
        };
    }

    // 3. DELETE /meteo/delete/{city}
    resource function delete delete/[string city]() returns json|error {
        if activeJobs.hasKey(city) {
            task:JobId jobId = activeJobs.get(city);
            check task:unscheduleJob(jobId);
            _ = activeJobs.remove(city);
        }
        _ = allJobs.remove(city);

        return {
            "status": "success",
            "message": "Job cancellato per " + city
        };
    }

    // 4. GET /meteo/jobs
    resource function get jobs() returns json {
        map<json> activeList = {};
        foreach string city in activeJobs.keys() {
            if allJobs.hasKey(city) {
                MeteoJob job = allJobs.get(city);
                activeList[city] = {
                    "city": city,
                    "lat": job.lat,
                    "lon": job.lon,
                    "status": "running"
                };
            }
        }
        return {
            "total_active": activeJobs.length(),
            "jobs": activeList
        };
    }

    // 5. GET /meteo/locations
    resource function get locations() returns json {
        map<json> allList = {};
        foreach string city in allJobs.keys() {
            MeteoJob job = allJobs.get(city);
            allList[city] = {
                "city": city,
                "lat": job.lat,
                "lon": job.lon,
                "status": job.isRunning ? "running" : "stopped"
            };
        }
        return {
            "total": allJobs.length(),
            "locations": allList
        };
    }
}