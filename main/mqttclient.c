#include "mqtt_client.h"
#include "esp_system.h"
#include "esp_event.h"
#include "esp_netif.h"
#include "esp_log.h"
#include "esp_mac.h"
#include "mode-s.h"
#include "secret.h"
#include "esp_ota_ops.h"

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
// #define CONFIG_BROKER_URL "mqtt://10.0.0.5:1883"
#define PLANEFRAME_TOPIC "plane"

esp_mqtt_client_config_t mqtt5_cfg = {
    .broker.address.uri = CONFIG_BROKER_URL,
    .session.protocol_ver = MQTT_PROTOCOL_V_5,
    .network.disable_auto_reconnect = true,
    .credentials.username = "espnode",
    .credentials.authentication.password = "nonprod",
    .session.last_will.topic = "topic/will",
    .session.last_will.msg = "i will leave",
    .session.last_will.msg_len = 12,
    .session.last_will.qos = 1,
    .session.last_will.retain = true,
};
static const char *TAG = "mqtt5_example";

static esp_mqtt_client_handle_t client;
static void mqtt5_event_handler(void *handler_args, esp_event_base_t base, int32_t event_id, void *event_data)
{
    ESP_LOGD(TAG, "Event dispatched from event loop base=%s, event_id=%" PRIi32, base, event_id);
    esp_mqtt_event_handle_t event = event_data;
    esp_mqtt_client_handle_t client = event->client;
    int msg_id;
    ESP_LOGD(TAG, "free heap size is %" PRIu32 ", minimum %" PRIu32, esp_get_free_heap_size(),
             esp_get_minimum_free_heap_size());

    switch ((esp_mqtt_event_id_t)event_id)
    {
    case MQTT_EVENT_CONNECTED:
        ESP_LOGI(TAG, "MQTT_EVENT_CONNECTED");
        msg_id = esp_mqtt_client_publish(client, "topic/qos1", "data_3", 0, 1, 1);
        ESP_LOGI(TAG, "sent publish successful, msg_id=%d", msg_id);
        break;

    case MQTT_EVENT_DISCONNECTED:
        ESP_LOGI(TAG, "MQTT_EVENT_DISCONNECTED");
        break;

    case MQTT_EVENT_SUBSCRIBED:
        ESP_LOGI(TAG, "MQTT_EVENT_SUBSCRIBED, msg_id=%d, reason code=0x%02x ", event->msg_id, (uint8_t)*event->data);
        msg_id = esp_mqtt_client_publish(client, "topic/qos0", "data", 0, 0, 0);
        ESP_LOGI(TAG, "sent publish successful, msg_id=%d", msg_id);
        break;

    case MQTT_EVENT_UNSUBSCRIBED:
        ESP_LOGI(TAG, "MQTT_EVENT_UNSUBSCRIBED, msg_id=%d", event->msg_id);
        esp_mqtt_client_disconnect(client);
        break;

    case MQTT_EVENT_PUBLISHED:
        ESP_LOGI(TAG, "MQTT_EVENT_PUBLISHED, msg_id=%d", event->msg_id);
        break;

    case MQTT_EVENT_DATA:
        ESP_LOGI(TAG, "MQTT_EVENT_DATA");
        ESP_LOGI(TAG, "TOPIC=%.*s", event->topic_len, event->topic);
        ESP_LOGI(TAG, "DATA=%.*s", event->data_len, event->data);
        break;

    case MQTT_EVENT_ERROR:
        ESP_LOGI(TAG, "MQTT_EVENT_ERROR");

        // if (event->error_handle->error_type == MQTT_ERROR_TYPE_TCP_TRANSPORT) {
        //     log_error_if_nonzero("reported from esp-tls", event->error_handle->esp_tls_last_esp_err);
        //     log_error_if_nonzero("reported from tls stack", event->error_handle->esp_tls_stack_err);
        //     log_error_if_nonzero("captured as transport's socket errno",  event->error_handle->esp_transport_sock_errno);
        //     ESP_LOGI(TAG, "Last errno string (%s)", strerror(event->error_handle->esp_transport_sock_errno));
        // }

        break;

    default:
        ESP_LOGI(TAG, "Other event id:%d", event->event_id);
        break;
    }
}

static int mqtt_ready;

static void mqtt_event_handler(void *handler_args, esp_event_base_t base, int32_t event_id, void *event_data)
{
    ESP_LOGD(TAG, "Event dispatched from event loop base=%s, event_id=%" PRIi32 "", base, event_id);
    esp_mqtt_event_handle_t event = event_data;
    esp_mqtt_client_handle_t client = event->client;
    int msg_id;

    switch ((esp_mqtt_event_id_t)event_id)
    {
    case MQTT_EVENT_CONNECTED:
        ESP_LOGI(TAG, "MQTT_EVENT_CONNECTED");
        mqtt_ready = 1;
        // msg_id = esp_mqtt_client_publish(client,PLANEFRAME_TOPIC, "helloooo",0,0,false);
        // ESP_LOGI(TAG, "sent publish successful, msg_id=%d", msg_id);
        break;

    case MQTT_EVENT_DISCONNECTED:
        mqtt_ready = 0;
        ESP_LOGI(TAG, "MQTT_EVENT_DISCONNECTED");
        break;

    case MQTT_EVENT_SUBSCRIBED:
        ESP_LOGI(TAG, "MQTT_EVENT_SUBSCRIBED, msg_id=%d, return code=0x%02x ", event->msg_id, (uint8_t)*event->data);
        break;

    case MQTT_EVENT_UNSUBSCRIBED:
        ESP_LOGI(TAG, "MQTT_EVENT_UNSUBSCRIBED, msg_id=%d", event->msg_id);
        break;

    case MQTT_EVENT_PUBLISHED:
        ESP_LOGI(TAG, "MQTT_EVENT_PUBLISHED, msg_id=%d", event->msg_id);
        break;

    case MQTT_EVENT_DATA:
        ESP_LOGI(TAG, "MQTT_EVENT_DATA");
        // printf("TOPIC=%.*s\r\n", event->topic_len, event->topic);
        // printf("DATA=%.*s\r\n", event->data_len, event->data);
        char* data = malloc(event->data_len);
        sprintf(data,"%.*s",event->data_len, event->data);
        if (strcmp("good",data)== 0)
        {
            esp_ota_mark_app_valid_cancel_rollback();         
        }
        break;

    case MQTT_EVENT_ERROR:
        ESP_LOGI(TAG, "MQTT_EVENT_ERROR");

        break;
    default:
        ESP_LOGI(TAG, "Other event id:%d", event->event_id);
        ESP_LOGI(TAG, "DATA=%.*s", event->data_len, event->data);
        break;
    }
}

static QueueHandle_t xFrameQueue = NULL;
struct transfer_message
{
    unsigned char msg[MODE_S_LONG_MSG_BYTES]; // Binary message
    int msgbits;                              // Number of bits in message
};
static uint8_t *mac;
static int mac_len;
static char *mac_string;
static int mac_string_len;
void init_mqtt()
{
    esp_mqtt_client_config_t mqtt_cfg = {
        .broker.address.uri = CONFIG_BROKER_URL,
        .session.last_will.topic = "topic/will",
        .session.last_will.msg = "i will leave",
        .session.last_will.msg_len = 12,
        .session.last_will.qos = 1,
        .session.last_will.retain = true,
        // .credentials.username = "espnode",
        // .credentials.authentication.password = "nonprod",
        // .broker.address.uri = "mqtt://test.mosquitto.org:1883",
    };
    xFrameQueue = xQueueCreate(5, sizeof(struct transfer_message));
    client = esp_mqtt_client_init(&mqtt_cfg);
    esp_mqtt_client_register_event(client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
    esp_mqtt_client_start(client);

    mac_len = esp_mac_addr_len_get(ESP_MAC_EFUSE_FACTORY);
    mac = malloc(mac_len);
    esp_efuse_mac_get_default(mac);
    mac_string_len = mac_len * 2;
    mac_string = malloc(mac_len);
    for (int i = 0; i < mac_len; i++)
    {
        sprintf(mac_string + i * 2, "%02X", mac[i]);
    }

    char* replace_string = "ota.%s.ok";

    int len = snprintf(NULL,0,replace_string,mac_string);
    ESP_LOGI(TAG,"it was gonna be %d long", len);
    char * ota_check_topic = malloc(len*sizeof(char));
    sprintf(ota_check_topic,replace_string,mac_string);

    while(!mqtt_ready)
    {
        vTaskDelay(pdMS_TO_TICKS(500));

        ESP_LOGI(TAG, "waiting for mqtt");    
    }

    
    int id = esp_mqtt_client_subscribe_single(client, ota_check_topic,1);
    if (id < 0)
    {
        ESP_LOGW(TAG,"couldn't subscribe? %d", id);
        esp_restart();   
    }
    int msg_id = esp_mqtt_client_publish(client, "ota.check", mac_string, 0, 0, 0);
    ESP_LOGI(TAG, "sent publish successful, msg_id=%d", msg_id);

}

int mqtt_is_ready()
{
    return mqtt_ready;
}

void enqueue_message(struct mode_s_msg *message)
{
    if (xFrameQueue)
    {
        struct transfer_message transfer;
        // transfer.msg = message->msg;
        memcpy(&transfer.msg, &message->msg, sizeof(unsigned char) * (message->msgbits / 8));
        transfer.msgbits = message->msgbits;
        // printf("%02X %02X\n", message->msg[0], transfer.msg[0]);
        // printf("We are sending what's at %p\n",message);
        xQueueSend(xFrameQueue,
                   (void *)&transfer,
                   0);
    }
}

void mqtt_task()
{
    init_mqtt();
    while (true)
    {
        struct transfer_message message;
        xQueueReceive(xFrameQueue, &message, portMAX_DELAY);
        printf("Sending\n");
        char outt[mac_string_len + 112 / 8 + 1];
        // char outt[112/8];
        for (int i = 0; i < mac_string_len; i++)
        {
            // fprintf(stdout, "%02X", mac[i]);
            // sprintf(outt + i * 2, "%c", mac_string[i]);
            outt[i] = mac[i];
        }
        outt[mac_string_len] = ':';
        for (int i = 0; i < message.msgbits / 8; i++)
        {
            sprintf(outt + mac_len * 2 + 1 + i * 2, "%02X", message.msg[i]);
        }

        // printf("\n %s recie\n", outt);

        // fprintf(stdout, "%02X was received\n", message);
        // char output[112] = "hallo";

        // fprintf(&output, "%02X", message);
        // printf("got %02X\n", message.msg[0]);
        //
        if (mqtt_ready)
        {
            int msg_id = esp_mqtt_client_publish(client, PLANEFRAME_TOPIC, outt, message.msgbits / 4 + 2 * mac_len + 1, 0, false);
            // ESP_LOGI(TAG, "also sent publish successful, msg_id=%d", msg_id);
            //  int msg_id = esp_mqtt_client_publish(client, PLANEFRAME_TOPIC, outt, mac_len*2+(message.msgbits/8), 0, false);
        }
    }
}

void send_mqtt(char *message)
{

    if (mqtt_ready)
    {
        int msg_id = esp_mqtt_client_publish(client, PLANEFRAME_TOPIC, message, 0, 0, false);
        ESP_LOGI(TAG, "also sent publish successful, msg_id=%d", msg_id);
    }
    // ESP_ERROR_CHECK(esp_netif_init());
    // int msg_id = esp_mqtt_client_publish(client,PLANEFRAME_TOPIC, message,0,0,false);
    // ESP_LOGI(TAG, "sent publish successful, msg_id=%d", msg_id);
    // X set up port forwarding for mqtt
    // confirm that it works
    // set up publishing
    // set up a/b
    // ???
    // profit
}