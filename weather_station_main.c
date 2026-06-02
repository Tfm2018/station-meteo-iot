/**
 * @file    weather_station_main.c
 * @brief   Station météo connectée IoT — Firmware STM32
 * @author  EL Hadji Fallou Mbacké Thiam
 *          Ingénieur Industriel Électromécanique — ESP Dakar / Bruxelles
 * @date    2024-2025
 *
 * @details Architecture matérielle :
 *
 *   [STM32F411RE Nucleo-64]
 *      ├── I2C1 (PB8/PB9) ──► BME280 (Température / Humidité / Pression)
 *      ├── I2C1            ──► BH1750 (Luminosité)
 *      ├── UART1 (PA9/PA10)──► ESP8266 Wi-Fi (MQTT via AT commands)
 *      ├── UART2 (PA2/PA3) ──► Debug / ST-Link
 *      └── TIM2            ──► Scheduler tâches périodiques (1 Hz)
 *
 *   Pipeline MQTT :
 *     STM32 → ESP8266 → Broker Mosquitto → Node-RED → InfluxDB → Grafana
 *
 *   Topics MQTT publiés :
 *     meteo/temperature    → float [°C]
 *     meteo/humidite       → float [%RH]
 *     meteo/pression       → float [hPa]
 *     meteo/luminosite     → float [lux]
 *     meteo/status         → JSON {uptime, heap, erreurs}
 *
 * @note    Environnement de développement :
 *          - STM32CubeIDE 1.15 / HAL Drivers STM32F4xx
 *          - FreeRTOS (optionnel, si multitâche activé)
 *          - Flasher via ST-Link V2
 */

#include "main.h"
#include "weather_station.h"
#include <stdio.h>
#include <string.h>
#include <math.h>

/* =========================================================
   DÉFINITIONS ET CONSTANTES
   ========================================================= */

/* Adresses I2C des capteurs */
#define BME280_ADDR_W      0xEC   /**< BME280 addr write (SDO = GND → 0x76<<1) */
#define BME280_ADDR_R      0xED   /**< BME280 addr read */
#define BH1750_ADDR_W      0x46   /**< BH1750 addr write (ADDR = GND → 0x23<<1) */
#define BH1750_ADDR_R      0x47

/* Registres BME280 */
#define BME280_REG_ID      0xD0
#define BME280_REG_RESET   0xE0
#define BME280_REG_CTRL_HUM  0xF2
#define BME280_REG_STATUS    0xF3
#define BME280_REG_CTRL_MEAS 0xF4
#define BME280_REG_CONFIG    0xF5
#define BME280_REG_PRESS_MSB 0xF7
#define BME280_CHIP_ID     0x60

/* MQTT */
#define MQTT_BROKER_IP     "192.168.1.100"
#define MQTT_BROKER_PORT   1883
#define MQTT_CLIENT_ID     "stm32_station_meteo_dakar"
#define MQTT_TOPIC_TEMP    "meteo/temperature"
#define MQTT_TOPIC_HUM     "meteo/humidite"
#define MQTT_TOPIC_PRESS   "meteo/pression"
#define MQTT_TOPIC_LUX     "meteo/luminosite"
#define MQTT_TOPIC_STATUS  "meteo/status"
#define MQTT_QOS           1
#define MQTT_RETAIN        0

/* Périodes de mesure et publication */
#define MEASURE_PERIOD_MS  2000   /**< Acquisition capteurs toutes les 2s */
#define PUBLISH_PERIOD_MS  10000  /**< Publication MQTT toutes les 10s */
#define AVERAGE_SAMPLES    5      /**< Moyenne glissante sur N mesures */

/* Seuils d'alerte */
#define TEMP_ALERT_HIGH    45.0f  /**< Alerte température haute [°C] */
#define TEMP_ALERT_LOW     5.0f   /**< Alerte température basse [°C] */
#define HUM_ALERT_HIGH     90.0f  /**< Alerte humidité haute [%] */
#define PRESS_ALERT_LOW    980.0f /**< Alerte pression basse [hPa] */

/* =========================================================
   HANDLES PÉRIPHÉRIQUES (générés par STM32CubeMX)
   ========================================================= */
I2C_HandleTypeDef  hi2c1;
UART_HandleTypeDef huart1;   /* ESP8266 */
UART_HandleTypeDef huart2;   /* Debug */
TIM_HandleTypeDef  htim2;

/* =========================================================
   STRUCTURES DE DONNÉES
   ========================================================= */

/** Données brutes de calibration BME280 */
typedef struct {
    uint16_t dig_T1; int16_t dig_T2, dig_T3;
    uint16_t dig_P1; int16_t dig_P2, dig_P3, dig_P4, dig_P5;
    int16_t  dig_P6, dig_P7, dig_P8, dig_P9;
    uint8_t  dig_H1; int16_t dig_H2; uint8_t dig_H3;
    int16_t  dig_H4, dig_H5; int8_t dig_H6;
    int32_t  t_fine;
} BME280_Calib_t;

/** Mesures environnementales */
typedef struct {
    float temperature_C;   /**< Température [°C] */
    float humidite_pct;    /**< Humidité relative [%] */
    float pression_hPa;    /**< Pression atmosphérique [hPa] */
    float luminosite_lux;  /**< Éclairement lumineux [lux] */
    uint8_t valid;         /**< Mesure valide (1) ou erreur (0) */
} Sensor_Data_t;

/** État du système */
typedef struct {
    uint32_t uptime_s;       /**< Temps de fonctionnement [s] */
    uint32_t nb_mesures;     /**< Nombre de mesures effectuées */
    uint32_t nb_mqtt_pub;    /**< Nombre de publications MQTT */
    uint32_t nb_erreurs;     /**< Compteur d'erreurs */
    uint8_t  mqtt_connected; /**< Connexion MQTT active */
    uint8_t  wifi_connected; /**< Connexion Wi-Fi active */
} System_Status_t;

/* =========================================================
   VARIABLES GLOBALES
   ========================================================= */
static BME280_Calib_t  bme280_calib;
static Sensor_Data_t   current_data;
static System_Status_t sys_status;

/* Buffers de moyennage */
static float temp_buf[AVERAGE_SAMPLES];
static float hum_buf[AVERAGE_SAMPLES];
static float press_buf[AVERAGE_SAMPLES];
static float lux_buf[AVERAGE_SAMPLES];
static uint8_t buf_idx = 0;

/* Buffers UART */
static char uart_tx_buf[256];
static char at_rx_buf[512];

/* =========================================================
   PROTOTYPES FONCTIONS
   ========================================================= */
static HAL_StatusTypeDef BME280_Init(void);
static HAL_StatusTypeDef BME280_ReadCalibration(void);
static HAL_StatusTypeDef BME280_ReadRaw(int32_t *adc_T, int32_t *adc_P, int32_t *adc_H);
static float BME280_CompensateTemperature(int32_t adc_T);
static float BME280_CompensatePressure(int32_t adc_P);
static float BME280_CompensateHumidity(int32_t adc_H);
static HAL_StatusTypeDef BH1750_Init(void);
static float BH1750_ReadLux(void);
static HAL_StatusTypeDef ESP8266_SendAT(const char *cmd, const char *expected, uint32_t timeout_ms);
static HAL_StatusTypeDef ESP8266_ConnectWiFi(const char *ssid, const char *pwd);
static HAL_StatusTypeDef MQTT_Connect(void);
static HAL_StatusTypeDef MQTT_Publish(const char *topic, const char *payload);
static void AcquireSensors(Sensor_Data_t *data);
static void PublishMQTT(const Sensor_Data_t *data);
static void CheckAlerts(const Sensor_Data_t *data);
static void Debug_Print(const char *msg);

/* =========================================================
   FONCTION PRINCIPALE
   ========================================================= */

/**
 * @brief  Point d'entrée principal — boucle infinie de supervision
 */
int main(void)
{
    /* Init HAL, Horloges, Périphériques */
    HAL_Init();
    SystemClock_Config();
    MX_GPIO_Init();
    MX_I2C1_Init();
    MX_USART1_UART_Init();   /* ESP8266 @ 115200 baud */
    MX_USART2_UART_Init();   /* Debug @ 115200 baud */
    MX_TIM2_Init();

    memset(&sys_status, 0, sizeof(sys_status));
    memset(&current_data, 0, sizeof(current_data));

    Debug_Print("\r\n===================================");
    Debug_Print("  Station Météo IoT — STM32F411");
    Debug_Print("  EL Hadji Fallou Mbacké Thiam");
    Debug_Print("===================================\r\n");

    /* Initialisation capteurs */
    if (BME280_Init() != HAL_OK) {
        Debug_Print("[ERREUR] BME280 non détecté — vérifier câblage I2C");
        sys_status.nb_erreurs++;
    } else {
        Debug_Print("[OK] BME280 initialisé (T/H/P)");
    }

    if (BH1750_Init() != HAL_OK) {
        Debug_Print("[WARN] BH1750 non détecté — luminosité indisponible");
    } else {
        Debug_Print("[OK] BH1750 initialisé (Luminosité)");
    }

    /* Connexion Wi-Fi */
    HAL_Delay(2000);
    if (ESP8266_ConnectWiFi("MON_SSID", "MON_PASSWORD") == HAL_OK) {
        sys_status.wifi_connected = 1;
        Debug_Print("[OK] Wi-Fi connecté");

        /* Connexion MQTT */
        if (MQTT_Connect() == HAL_OK) {
            sys_status.mqtt_connected = 1;
            Debug_Print("[OK] MQTT connecté → broker Mosquitto");
        } else {
            Debug_Print("[ERREUR] Connexion MQTT échouée");
        }
    } else {
        Debug_Print("[ERREUR] Wi-Fi non connecté — mode hors-ligne");
    }

    /* Démarrage timer scheduler */
    HAL_TIM_Base_Start_IT(&htim2);

    uint32_t last_measure = 0;
    uint32_t last_publish  = 0;

    Debug_Print("\r\n[START] Boucle de supervision démarrée\r\n");

    /* ── BOUCLE PRINCIPALE ─────────────────────────────── */
    while (1)
    {
        uint32_t now = HAL_GetTick();

        /* Acquisition capteurs (toutes les MEASURE_PERIOD_MS) */
        if (now - last_measure >= MEASURE_PERIOD_MS)
        {
            last_measure = now;
            AcquireSensors(&current_data);

            if (current_data.valid) {
                /* Affichage debug série */
                snprintf(uart_tx_buf, sizeof(uart_tx_buf),
                    "[MESURE] T=%.1f°C  H=%.1f%%  P=%.1fhPa  L=%.0flux",
                    current_data.temperature_C,
                    current_data.humidite_pct,
                    current_data.pression_hPa,
                    current_data.luminosite_lux);
                Debug_Print(uart_tx_buf);

                /* Vérification des seuils d'alerte */
                CheckAlerts(&current_data);

                sys_status.nb_mesures++;
            }
        }

        /* Publication MQTT (toutes les PUBLISH_PERIOD_MS) */
        if (now - last_publish >= PUBLISH_PERIOD_MS)
        {
            last_publish = now;

            if (sys_status.mqtt_connected && current_data.valid) {
                PublishMQTT(&current_data);
            }
        }

        sys_status.uptime_s = now / 1000;
        HAL_PWR_EnterSLEEPMode(PWR_MAINREGULATOR_ON, PWR_SLEEPENTRY_WFI);
    }
}

/* =========================================================
   INITIALISATION BME280
   ========================================================= */

/**
 * @brief  Initialise le capteur BME280 en mode normal
 *         oversampling x2 T/P/H, filtre IIR 4
 */
static HAL_StatusTypeDef BME280_Init(void)
{
    uint8_t chip_id = 0;
    uint8_t reg;

    /* Vérification chip ID */
    reg = BME280_REG_ID;
    if (HAL_I2C_Master_Transmit(&hi2c1, BME280_ADDR_W, &reg, 1, 100) != HAL_OK) return HAL_ERROR;
    if (HAL_I2C_Master_Receive(&hi2c1, BME280_ADDR_R, &chip_id, 1, 100) != HAL_OK) return HAL_ERROR;
    if (chip_id != BME280_CHIP_ID) return HAL_ERROR;

    /* Reset logiciel */
    uint8_t reset_cmd[2] = {BME280_REG_RESET, 0xB6};
    HAL_I2C_Master_Transmit(&hi2c1, BME280_ADDR_W, reset_cmd, 2, 100);
    HAL_Delay(10);

    /* Lecture calibration */
    BME280_ReadCalibration();

    /* Configuration : oversampling x2 T/P/H, filtre IIR x4, standby 500ms */
    uint8_t cfg_hum[2]  = {BME280_REG_CTRL_HUM,  0x02}; /* H osrs x2 */
    uint8_t cfg_meas[2] = {BME280_REG_CTRL_MEAS, 0x57}; /* T/P osrs x2, mode normal */
    uint8_t cfg_filt[2] = {BME280_REG_CONFIG,    0x10}; /* filtre IIR x4 */

    HAL_I2C_Master_Transmit(&hi2c1, BME280_ADDR_W, cfg_hum,  2, 100);
    HAL_I2C_Master_Transmit(&hi2c1, BME280_ADDR_W, cfg_filt, 2, 100);
    HAL_I2C_Master_Transmit(&hi2c1, BME280_ADDR_W, cfg_meas, 2, 100);
    HAL_Delay(100);

    return HAL_OK;
}

/* =========================================================
   LECTURE ET COMPENSATION BME280
   ========================================================= */

static HAL_StatusTypeDef BME280_ReadRaw(int32_t *adc_T, int32_t *adc_P, int32_t *adc_H)
{
    uint8_t buf[8];
    uint8_t reg = BME280_REG_PRESS_MSB;

    if (HAL_I2C_Master_Transmit(&hi2c1, BME280_ADDR_W, &reg, 1, 100) != HAL_OK) return HAL_ERROR;
    if (HAL_I2C_Master_Receive(&hi2c1,  BME280_ADDR_R, buf, 8, 100) != HAL_OK)  return HAL_ERROR;

    *adc_P = (int32_t)(((uint32_t)buf[0]<<12) | ((uint32_t)buf[1]<<4) | (buf[2]>>4));
    *adc_T = (int32_t)(((uint32_t)buf[3]<<12) | ((uint32_t)buf[4]<<4) | (buf[5]>>4));
    *adc_H = (int32_t)(((uint32_t)buf[6]<<8)  |  (uint32_t)buf[7]);
    return HAL_OK;
}

/** Compensation température selon datasheet BME280 §8.2 */
static float BME280_CompensateTemperature(int32_t adc_T)
{
    int32_t var1 = ((((adc_T>>3) - ((int32_t)bme280_calib.dig_T1<<1)))
                   * ((int32_t)bme280_calib.dig_T2)) >> 11;
    int32_t var2 = (((((adc_T>>4) - ((int32_t)bme280_calib.dig_T1))
                   * ((adc_T>>4) - ((int32_t)bme280_calib.dig_T1))) >> 12)
                   * ((int32_t)bme280_calib.dig_T3)) >> 14;
    bme280_calib.t_fine = var1 + var2;
    return (float)((bme280_calib.t_fine * 5 + 128) >> 8) / 100.0f;
}

/** Compensation pression selon datasheet BME280 §8.2 */
static float BME280_CompensatePressure(int32_t adc_P)
{
    int64_t var1, var2, p;
    var1 = ((int64_t)bme280_calib.t_fine) - 128000;
    var2 = var1 * var1 * (int64_t)bme280_calib.dig_P6;
    var2 = var2 + ((var1 * (int64_t)bme280_calib.dig_P5) << 17);
    var2 = var2 + (((int64_t)bme280_calib.dig_P4) << 35);
    var1 = ((var1 * var1 * (int64_t)bme280_calib.dig_P3) >> 8)
         + ((var1 * (int64_t)bme280_calib.dig_P2) << 12);
    var1 = (((int64_t)1 << 47) + var1) * ((int64_t)bme280_calib.dig_P1) >> 33;
    if (var1 == 0) return 0.0f;
    p = 1048576 - adc_P;
    p = (((p << 31) - var2) * 3125) / var1;
    var1 = (((int64_t)bme280_calib.dig_P9) * (p >> 13) * (p >> 13)) >> 25;
    var2 = (((int64_t)bme280_calib.dig_P8) * p) >> 19;
    p = ((p + var1 + var2) >> 8) + (((int64_t)bme280_calib.dig_P7) << 4);
    return (float)p / 25600.0f;  /* hPa */
}

/** Compensation humidité selon datasheet BME280 §8.2 */
static float BME280_CompensateHumidity(int32_t adc_H)
{
    int32_t x1 = bme280_calib.t_fine - 76800;
    x1 = (((((adc_H << 14) - (((int32_t)bme280_calib.dig_H4) << 20)
        - (((int32_t)bme280_calib.dig_H5) * x1)) + 16384) >> 15)
        * (((((((x1 * ((int32_t)bme280_calib.dig_H6)) >> 10)
        * (((x1 * ((int32_t)bme280_calib.dig_H3)) >> 11) + 32768)) >> 10)
        + 2097152) * ((int32_t)bme280_calib.dig_H2) + 8192) >> 14));
    x1 -= (((((x1 >> 15) * (x1 >> 15)) >> 7) * ((int32_t)bme280_calib.dig_H1)) >> 4);
    x1  = (x1 < 0) ? 0 : ((x1 > 419430400) ? 419430400 : x1);
    float h = (float)(x1 >> 12) / 1024.0f;
    return (h < 0.0f) ? 0.0f : (h > 100.0f) ? 100.0f : h;
}

/* =========================================================
   LECTURE BH1750
   ========================================================= */

static HAL_StatusTypeDef BH1750_Init(void)
{
    uint8_t cmd = 0x10;  /* Continuous H-Resolution Mode (1 lux) */
    return HAL_I2C_Master_Transmit(&hi2c1, BH1750_ADDR_W, &cmd, 1, 100);
}

static float BH1750_ReadLux(void)
{
    uint8_t buf[2];
    if (HAL_I2C_Master_Receive(&hi2c1, BH1750_ADDR_R, buf, 2, 100) != HAL_OK)
        return -1.0f;
    uint16_t raw = ((uint16_t)buf[0] << 8) | buf[1];
    return (float)raw / 1.2f;
}

/* =========================================================
   ACQUISITION CAPTEURS (avec moyenne glissante)
   ========================================================= */

static void AcquireSensors(Sensor_Data_t *data)
{
    int32_t adc_T, adc_P, adc_H;
    data->valid = 0;

    if (BME280_ReadRaw(&adc_T, &adc_P, &adc_H) != HAL_OK) {
        sys_status.nb_erreurs++;
        Debug_Print("[ERREUR] Lecture BME280 échouée");
        return;
    }

    /* Calcul avec compensation */
    temp_buf[buf_idx]  = BME280_CompensateTemperature(adc_T);
    press_buf[buf_idx] = BME280_CompensatePressure(adc_P);
    hum_buf[buf_idx]   = BME280_CompensateHumidity(adc_H);
    lux_buf[buf_idx]   = BH1750_ReadLux();
    buf_idx = (buf_idx + 1) % AVERAGE_SAMPLES;

    /* Moyenne glissante */
    float sum_T=0, sum_P=0, sum_H=0, sum_L=0;
    for (int i = 0; i < AVERAGE_SAMPLES; i++) {
        sum_T += temp_buf[i];
        sum_P += press_buf[i];
        sum_H += hum_buf[i];
        sum_L += (lux_buf[i] > 0) ? lux_buf[i] : 0;
    }
    data->temperature_C  = sum_T / AVERAGE_SAMPLES;
    data->pression_hPa   = sum_P / AVERAGE_SAMPLES;
    data->humidite_pct   = sum_H / AVERAGE_SAMPLES;
    data->luminosite_lux = sum_L / AVERAGE_SAMPLES;
    data->valid = 1;
}

/* =========================================================
   PUBLICATION MQTT VIA ESP8266 (AT Commands)
   ========================================================= */

/**
 * @brief  Publie toutes les métriques sur MQTT
 *         Format payload : valeur flottante simple (float)
 *         Topic status   : JSON compact
 */
static void PublishMQTT(const Sensor_Data_t *data)
{
    char payload[64];

    /* Température */
    snprintf(payload, sizeof(payload), "%.2f", data->temperature_C);
    MQTT_Publish(MQTT_TOPIC_TEMP, payload);

    /* Humidité */
    snprintf(payload, sizeof(payload), "%.2f", data->humidite_pct);
    MQTT_Publish(MQTT_TOPIC_HUM, payload);

    /* Pression */
    snprintf(payload, sizeof(payload), "%.2f", data->pression_hPa);
    MQTT_Publish(MQTT_TOPIC_PRESS, payload);

    /* Luminosité */
    snprintf(payload, sizeof(payload), "%.1f", data->luminosite_lux);
    MQTT_Publish(MQTT_TOPIC_LUX, payload);

    /* Status JSON */
    snprintf(payload, sizeof(payload),
        "{\"up\":%lu,\"mes\":%lu,\"err\":%lu}",
        sys_status.uptime_s, sys_status.nb_mesures, sys_status.nb_erreurs);
    MQTT_Publish(MQTT_TOPIC_STATUS, payload);

    sys_status.nb_mqtt_pub++;

    snprintf(uart_tx_buf, sizeof(uart_tx_buf),
        "[MQTT] Publication #%lu envoyée", sys_status.nb_mqtt_pub);
    Debug_Print(uart_tx_buf);
}

/* =========================================================
   GESTION DES ALERTES
   ========================================================= */

static void CheckAlerts(const Sensor_Data_t *data)
{
    if (data->temperature_C > TEMP_ALERT_HIGH) {
        snprintf(uart_tx_buf, sizeof(uart_tx_buf),
            "[ALERTE] TEMP HAUTE : %.1f°C > %.1f°C",
            data->temperature_C, TEMP_ALERT_HIGH);
        Debug_Print(uart_tx_buf);
        MQTT_Publish("meteo/alerte", "{\"type\":\"TEMP_HAUTE\",\"niveau\":\"WARNING\"}");
        HAL_GPIO_WritePin(LED_ALERT_GPIO_Port, LED_ALERT_Pin, GPIO_PIN_SET);
    } else if (data->temperature_C < TEMP_ALERT_LOW) {
        Debug_Print("[ALERTE] TEMP BASSE détectée");
        MQTT_Publish("meteo/alerte", "{\"type\":\"TEMP_BASSE\",\"niveau\":\"WARNING\"}");
    } else {
        HAL_GPIO_WritePin(LED_ALERT_GPIO_Port, LED_ALERT_Pin, GPIO_PIN_RESET);
    }

    if (data->humidite_pct > HUM_ALERT_HIGH) {
        Debug_Print("[ALERTE] HUMIDITE HAUTE — risque condensation");
        MQTT_Publish("meteo/alerte", "{\"type\":\"HUM_HAUTE\",\"niveau\":\"INFO\"}");
    }

    if (data->pression_hPa < PRESS_ALERT_LOW) {
        Debug_Print("[ALERTE] PRESSION BASSE — perturbation météo");
        MQTT_Publish("meteo/alerte", "{\"type\":\"PRESS_BASSE\",\"niveau\":\"INFO\"}");
    }
}

/* =========================================================
   UTILITAIRES ESP8266 / MQTT
   ========================================================= */

static HAL_StatusTypeDef ESP8266_SendAT(const char *cmd, const char *expected, uint32_t timeout_ms)
{
    memset(at_rx_buf, 0, sizeof(at_rx_buf));
    HAL_UART_Transmit(&huart1, (uint8_t *)cmd, strlen(cmd), 1000);
    HAL_UART_Receive(&huart1, (uint8_t *)at_rx_buf, sizeof(at_rx_buf)-1, timeout_ms);
    return (strstr(at_rx_buf, expected) != NULL) ? HAL_OK : HAL_ERROR;
}

static HAL_StatusTypeDef ESP8266_ConnectWiFi(const char *ssid, const char *pwd)
{
    char cmd[128];
    ESP8266_SendAT("AT\r\n", "OK", 1000);
    ESP8266_SendAT("AT+CWMODE=1\r\n", "OK", 2000);
    snprintf(cmd, sizeof(cmd), "AT+CWJAP=\"%s\",\"%s\"\r\n", ssid, pwd);
    return ESP8266_SendAT(cmd, "WIFI GOT IP", 15000);
}

static HAL_StatusTypeDef MQTT_Connect(void)
{
    char cmd[256];
    snprintf(cmd, sizeof(cmd),
        "AT+MQTTCONN=0,\"%s\",%d,1\r\n", MQTT_BROKER_IP, MQTT_BROKER_PORT);
    ESP8266_SendAT("AT+MQTTUSERCFG=0,1,\"" MQTT_CLIENT_ID "\",\"\",\"\",0,0,\"\"\r\n", "OK", 3000);
    return ESP8266_SendAT(cmd, "OK", 10000);
}

static HAL_StatusTypeDef MQTT_Publish(const char *topic, const char *payload)
{
    char cmd[512];
    snprintf(cmd, sizeof(cmd),
        "AT+MQTTPUB=0,\"%s\",\"%s\",%d,%d\r\n",
        topic, payload, MQTT_QOS, MQTT_RETAIN);
    return ESP8266_SendAT(cmd, "OK", 3000);
}

static void Debug_Print(const char *msg)
{
    HAL_UART_Transmit(&huart2, (uint8_t *)msg, strlen(msg), 500);
    HAL_UART_Transmit(&huart2, (uint8_t *)"\r\n", 2, 100);
}

/* ─── Handler TIM2 (callback scheduler 1 Hz) ─────────── */
void HAL_TIM_PeriodElapsedCallback(TIM_HandleTypeDef *htim)
{
    if (htim->Instance == TIM2) {
        /* Clignotement LED heartbeat */
        HAL_GPIO_TogglePin(LED_HEARTBEAT_GPIO_Port, LED_HEARTBEAT_Pin);
    }
}
