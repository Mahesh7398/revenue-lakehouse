import unittest
from lakehouse.api import create_app


class ApiContractTests(unittest.TestCase):

    def test_openapi_response_models(self):
        schema = create_app().openapi()

        for path, model in [
            ("/health", "HealthResponse"),
            ("/revenue", "RevenueResponse")
        ]:
            response = schema["paths"][path]["get"]["responses"]["200"]
            self.assertEqual(
                response["content"]["application/json"]["schema"]["$ref"],
                f"#/components/schemas/{model}"
            )

        schemas = schema["components"]["schemas"]

        self.assertEqual(
            schemas["RevenueRow"]["properties"]["revenue_cents"]["type"],
            "integer"
        )
