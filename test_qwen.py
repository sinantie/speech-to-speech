from openai import OpenAI

client = OpenAI(
    api_key="tgp_v1_0omRbWCgPiux8lA2Uz5r5FrCqbPgVR4f-FaZICWb_CU",
    base_url="https://api.together.xyz/v1",
)

response = client.chat.completions.create(
    model="Qwen/Qwen2.5-7B-Instruct-Turbo",
    messages=[
        {"role": "user", "content": "Say hello in Greek"}
    ],
)

print(response.choices[0].message.content)
