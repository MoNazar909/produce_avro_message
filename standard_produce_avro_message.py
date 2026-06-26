#!/usr/bin/env python3
"""
Produces Avro-encoded messages to Confluent Cloud via REST Produce API.
Usage:
  Single message:  python produce_avro_message.py
  Loop (load test): python produce_avro_message.py --loop --sleep 1
"""

import io
import base64
import json
import struct
import time
import argparse
import urllib.request
import urllib.error

# =============================================================================
# CONFIGURATION -- Replace these placeholders before running
# =============================================================================
REST_PROXY_URL  = "https://YOUR_REST_PROXY_URL"       # e.g. https://pkc-xxxxx.us-east-2.aws.confluent.cloud:443
CLUSTER_ID      = "YOUR_CLUSTER_ID"                    # e.g. lkc-zmm6pp3
TOPIC           = "standard-eda-bentechdata-eoi"
API_KEY         = "YOUR_API_KEY"
API_SECRET      = "YOUR_API_SECRET"
KEY_SCHEMA_ID   = 0   # Replace with your key schema ID   e.g. 100173
VALUE_SCHEMA_ID = 0   # Replace with your value schema ID e.g. 100172
# =============================================================================

# Key payload
KEY_PAYLOAD = {
    "kafka_key": "10185501-5001-Workday-EvidenceOfInsurability"
}

# Value payload
VALUE_PAYLOAD = {
    "eventMetaData": {
        "messageSource":      "EDA-IBTE",
        "messageVersion":     "v45.0",
        "correlationId":      "adfda-324324-asdfadsf-34324",
        "groupId":            "10185501",
        "targetBentech":      "Workday",
        "targetHostname":     "https://wd2-impl-services1.workday.com/ccx/service/standard_gms3/Benefits_Administration/v45.0",
        "targetTokenHostname":"https://wd2-impl-services1.workday.com/ccx/oauth2/standard_gms3/token",
        "eventType":          "BenefitsEOI",
        "contentType":        "application/avro",
        "workerId":           "5001"
    },
    "eventData": {
        "transmission": {
            "transmissionGuid":    "9106afe7-ade6-4263-b053-20433c425479",
            "senderName":          "TheStandard",
            "senderPlatformName":  "TheStandard",
            "receiverName":        "Workday",
            "creationDateTime":    "2026-04-09T18:18:13Z",
            "testProductionCode":  "Test",
            "transmissionTypeCode":"Changes Only",
            "employer": [
                {
                    "employerPartyId":       "2356478",
                    "masterAgreementNumber": "10185501",
                    "employerName":          "Workday SSO Test",
                    "employee": [
                        {
                            "employeePartyId":              "987654321",
                            "employeeSocialSecurityNumber": "123456789",
                            "employeeIdentifier":           "5001",
                            "employeeName": {
                                "firstName": "Connie",
                                "lastName":  "Tester"
                            },
                            "coverage": [
                                {
                                    "coverageId":            "4311",
                                    "groupPolicyNumber":     "999999",
                                    "productTypeCode":       "Life",
                                    "benefitPlanIdentifier": "TheStandard_Buy_Up_LTD",
                                    "coverageInsured": [
                                        {"insuredPartyId": "123456789"}
                                    ],
                                    "underwritingStatus": {
                                        "underwritingDecisionCode":          "DECLINED",
                                        "underwritingDecisionEffectiveDate": "2026-07-01",
                                        "underwritingApprovedBenefitAmount": "500000.00",
                                        "totalBenefitAmount":                "1000000.00",
                                        "applicationStatusCode":             "Completed",
                                        "applicationStatusDateTime":         "2026-04-09T18:18:13Z"
                                    }
                                }
                            ]
                        }
                    ]
                }
            ],
            "audit": {
                "auditId":                          "b14ce35c-888d-4614-92e7-e3bdaf816bcb",
                "employerRecordQuantity":           1,
                "employeeRecordQuantity":           1,
                "dependentRecordQuantity":          0,
                "coverageRecordQuantity":           1,
                "underwritingStatusRecordQuantity": 1
            }
        }
    }
}


def encode_avro_with_schema_id(schema_id: int, payload: dict) -> str:
    """
    Encodes payload following Confluent wire format:
    [0x00] [4-byte schema ID] [avro binary data]
    Then base64 encodes the result.

    Since we are using the REST API with BINARY type, we use fastavro
    to binary-encode the payload.
    """
    import fastavro

    # Load the appropriate schema based on schema_id
    if schema_id == KEY_SCHEMA_ID:
        schema = fastavro.parse_schema(KEY_SCHEMA)
    else:
        schema = fastavro.parse_schema(VALUE_SCHEMA)

    # Write magic byte + schema ID
    buf = io.BytesIO()
    buf.write(b'\x00')
    buf.write(struct.pack('>I', schema_id))

    # Write Avro binary encoded data
    fastavro.schemaless_writer(buf, schema, payload)

    return base64.b64encode(buf.getvalue()).decode('utf-8')


def produce_message():
    """Produces one Avro message to the topic."""

    # Encode key and value
    key_encoded   = encode_avro_with_schema_id(KEY_SCHEMA_ID,   KEY_PAYLOAD)
    value_encoded = encode_avro_with_schema_id(VALUE_SCHEMA_ID, VALUE_PAYLOAD)

    # Build request body
    body = {
        "key":   {"type": "BINARY", "data": key_encoded},
        "value": {"type": "BINARY", "data": value_encoded}
    }

    url = f"{REST_PROXY_URL}/kafka/v3/clusters/{CLUSTER_ID}/topics/{TOPIC}/records"

    credentials = base64.b64encode(f"{API_KEY}:{API_SECRET}".encode()).decode()

    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode('utf-8'),
        headers={
            'Content-Type':  'application/json',
            'Authorization': f'Basic {credentials}'
        },
        method='POST'
    )

    try:
        with urllib.request.urlopen(req) as resp:
            result = json.loads(resp.read().decode())
            print(f"Produced to partition {result.get('partition_id')}, offset {result.get('offset')}")
    except urllib.error.HTTPError as e:
        print(f"Error {e.code}: {e.read().decode()}")


# =============================================================================
# Schemas (loaded from your .avsc files)
# =============================================================================
KEY_SCHEMA = {
    "type": "record",
    "name": "KafkaKey",
    "namespace": "com.standardinsurance.eoi",
    "fields": [
        {
            "name": "kafka_key",
            "type": "string",
            "doc": "Kafka message key: GroupId-WorkerId-Target_BENTECH-EventType"
        }
    ]
}

VALUE_SCHEMA = {
    "type": "record",
    "name": "EvidenceOfInsurability",
    "namespace": "com.standardinsurance.eoi",
    "fields": [
        {
            "name": "eventMetaData",
            "type": ["null", {
                "type": "record",
                "name": "EventMetaData",
                "namespace": "com.standardinsurance.eoi",
                "fields": [
                    {"name": "messageSource",      "type": ["null", "string"], "default": None},
                    {"name": "messageVersion",      "type": ["null", "string"], "default": None},
                    {"name": "correlationId",       "type": ["null", "string"], "default": None},
                    {"name": "groupId",             "type": ["null", "string"], "default": None},
                    {"name": "targetBentech",       "type": ["null", "string"], "default": None},
                    {"name": "targetHostname",      "type": ["null", "string"], "default": None},
                    {"name": "targetTokenHostname", "type": ["null", "string"], "default": None},
                    {"name": "eventType",           "type": ["null", "string"], "default": None},
                    {"name": "contentType",         "type": ["null", "string"], "default": None},
                    {"name": "workerId",            "type": ["null", "string"], "default": None}
                ]
            }],
            "default": None
        },
        {
            "name": "eventData",
            "type": ["null", {
                "type": "record",
                "name": "EventData",
                "namespace": "com.standardinsurance.eoi",
                "fields": [
                    {
                        "name": "transmission",
                        "type": ["null", {
                            "type": "record",
                            "name": "Transmission",
                            "namespace": "com.standardinsurance.eoi",
                            "fields": [
                                {"name": "transmissionGuid",    "type": ["null", "string"], "default": None},
                                {"name": "senderName",          "type": ["null", "string"], "default": None},
                                {"name": "senderPlatformName",  "type": ["null", "string"], "default": None},
                                {"name": "receiverName",        "type": ["null", "string"], "default": None},
                                {"name": "creationDateTime",    "type": ["null", "string"], "default": None},
                                {"name": "testProductionCode",  "type": ["null", "string"], "default": None},
                                {"name": "transmissionTypeCode","type": ["null", "string"], "default": None},
                                {
                                    "name": "employer",
                                    "type": ["null", {
                                        "type": "array",
                                        "items": {
                                            "type": "record",
                                            "name": "Employer",
                                            "namespace": "com.standardinsurance.eoi",
                                            "fields": [
                                                {"name": "employerPartyId",       "type": ["null", "string"], "default": None},
                                                {"name": "masterAgreementNumber", "type": ["null", "string"], "default": None},
                                                {"name": "employerName",          "type": ["null", "string"], "default": None},
                                                {
                                                    "name": "employee",
                                                    "type": ["null", {
                                                        "type": "array",
                                                        "items": {
                                                            "type": "record",
                                                            "name": "Employee",
                                                            "namespace": "com.standardinsurance.eoi",
                                                            "fields": [
                                                                {"name": "employeePartyId",              "type": ["null", "string"], "default": None},
                                                                {"name": "employeeSocialSecurityNumber", "type": ["null", "string"], "default": None},
                                                                {"name": "employeeIdentifier",           "type": ["null", "string"], "default": None},
                                                                {
                                                                    "name": "employeeName",
                                                                    "type": ["null", {
                                                                        "type": "record",
                                                                        "name": "EmployeeName",
                                                                        "namespace": "com.standardinsurance.eoi",
                                                                        "fields": [
                                                                            {"name": "firstName", "type": ["null", "string"], "default": None},
                                                                            {"name": "lastName",  "type": ["null", "string"], "default": None}
                                                                        ]
                                                                    }],
                                                                    "default": None
                                                                },
                                                                {
                                                                    "name": "coverage",
                                                                    "type": ["null", {
                                                                        "type": "array",
                                                                        "items": {
                                                                            "type": "record",
                                                                            "name": "Coverage",
                                                                            "namespace": "com.standardinsurance.eoi",
                                                                            "fields": [
                                                                                {"name": "coverageId",            "type": ["null", "string"], "default": None},
                                                                                {"name": "groupPolicyNumber",     "type": ["null", "string"], "default": None},
                                                                                {"name": "productTypeCode",       "type": ["null", "string"], "default": None},
                                                                                {"name": "benefitPlanIdentifier", "type": ["null", "string"], "default": None},
                                                                                {
                                                                                    "name": "coverageInsured",
                                                                                    "type": ["null", {
                                                                                        "type": "array",
                                                                                        "items": {
                                                                                            "type": "record",
                                                                                            "name": "CoverageInsured",
                                                                                            "namespace": "com.standardinsurance.eoi",
                                                                                            "fields": [
                                                                                                {"name": "insuredPartyId", "type": ["null", "string"], "default": None}
                                                                                            ]
                                                                                        }
                                                                                    }],
                                                                                    "default": None
                                                                                },
                                                                                {
                                                                                    "name": "underwritingStatus",
                                                                                    "type": ["null", {
                                                                                        "type": "record",
                                                                                        "name": "UnderwritingStatus",
                                                                                        "namespace": "com.standardinsurance.eoi",
                                                                                        "fields": [
                                                                                            {"name": "underwritingDecisionCode",          "type": ["null", "string"], "default": None},
                                                                                            {"name": "underwritingDecisionEffectiveDate", "type": ["null", "string"], "default": None},
                                                                                            {"name": "underwritingApprovedBenefitAmount", "type": ["null", "string"], "default": None},
                                                                                            {"name": "totalBenefitAmount",                "type": ["null", "string"], "default": None},
                                                                                            {"name": "applicationStatusCode",             "type": ["null", "string"], "default": None},
                                                                                            {"name": "applicationStatusDateTime",         "type": ["null", "string"], "default": None}
                                                                                        ]
                                                                                    }],
                                                                                    "default": None
                                                                                }
                                                                            ]
                                                                        }
                                                                    }],
                                                                    "default": None
                                                                }
                                                            ]
                                                        }
                                                    }],
                                                    "default": None
                                                }
                                            ]
                                        }
                                    }],
                                    "default": None
                                },
                                {
                                    "name": "audit",
                                    "type": ["null", {
                                        "type": "record",
                                        "name": "Audit",
                                        "namespace": "com.standardinsurance.eoi",
                                        "fields": [
                                            {"name": "auditId",                          "type": ["null", "string"], "default": None},
                                            {"name": "employerRecordQuantity",           "type": ["null", "int"],    "default": None},
                                            {"name": "employeeRecordQuantity",           "type": ["null", "int"],    "default": None},
                                            {"name": "dependentRecordQuantity",          "type": ["null", "int"],    "default": None},
                                            {"name": "coverageRecordQuantity",           "type": ["null", "int"],    "default": None},
                                            {"name": "underwritingStatusRecordQuantity", "type": ["null", "int"],    "default": None}
                                        ]
                                    }],
                                    "default": None
                                }
                            ]
                        }],
                        "default": None
                    }
                ]
            }],
            "default": None
        }
    ]
}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--loop',  action='store_true', help='Run in a loop continuously')
    parser.add_argument('--sleep', type=float, default=1.0, help='Seconds between messages in loop mode (default: 1)')
    args = parser.parse_args()

    try:
        import fastavro
    except ImportError:
        print("fastavro not installed. Run: pip install fastavro")
        exit(1)

    if args.loop:
        print(f"Producing messages every {args.sleep}s. Press Ctrl+C to stop.")
        count = 0
        while True:
            produce_message()
            count += 1
            print(f"Total messages sent: {count}")
            time.sleep(args.sleep)
    else:
        produce_message()
