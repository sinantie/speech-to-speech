from openai import OpenAI

client = OpenAI(
    api_key="tgp_v1_0omRbWCgPiux8lA2Uz5r5FrCqbPgVR4f-FaZICWb_CU",
    base_url="https://api.together.xyz/v1"
)

response = client.responses.create(
    model="zai-org/GLM-5.2",
    input="Say hello in Greek"
)

print(response.output_text)
