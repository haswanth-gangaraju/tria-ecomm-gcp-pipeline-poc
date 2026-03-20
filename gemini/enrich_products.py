"""
enrich_products.py — Google Gemini API integration for product catalogue enrichment.

Reads products from a JSON file, sends each to Gemini for:
  - Category tag generation (3-5 tags)
  - Sentiment score from review text
  - Search embedding hint (10-word summary)

Outputs enriched products as JSON for loading into BigQuery dim_product.

Usage:
  export GOOGLE_API_KEY=<your_gemini_api_key>
  python gemini/enrich_products.py --input sample_data/products.json --output enriched_products.json

Note: Requires google-generativeai package.
  pip install google-generativeai
"""

import os
import json
import time
import argparse
import re
from pathlib import Path

try:
    import google.generativeai as genai
    GEMINI_AVAILABLE = True
except ImportError:
    GEMINI_AVAILABLE = False
    print("WARNING: google-generativeai not installed. Running in mock mode.")


MOCK_ENRICHMENTS = {
    "default": {
        "category_tags": ["lifestyle", "everyday", "popular", "trending", "value"],
        "sentiment_score": 0.75,
        "search_embedding_hint": "quality product suitable for everyday use across multiple occasions"
    }
}


def configure_gemini():
    api_key = os.environ.get("GOOGLE_API_KEY")
    if not api_key:
        raise ValueError("GOOGLE_API_KEY environment variable not set.")
    genai.configure(api_key=api_key)
    return genai.GenerativeModel("gemini-pro")


def build_enrichment_prompt(product_name: str, description: str, reviews: list[str]) -> str:
    review_sample = " | ".join(reviews[:3]) if reviews else "No reviews available."
    return f"""
You are a product data enrichment specialist for an ecommerce platform.

Product Name: {product_name}
Description: {description}
Customer Reviews (sample): {review_sample}

Please return a JSON object with exactly these fields:
{{
  "category_tags": ["tag1", "tag2", "tag3"],  // 3-5 relevant product tags
  "sentiment_score": 0.82,                     // float 0.0-1.0, average sentiment from reviews
  "search_embedding_hint": "concise 10-word summary for search indexing"
}}

Return ONLY valid JSON, no explanation.
"""


def enrich_product_gemini(model, product: dict) -> dict:
    """Enrich a single product via Gemini API."""
    prompt = build_enrichment_prompt(
        product_name=product.get("product_name", ""),
        description=product.get("description", ""),
        reviews=product.get("reviews", [])
    )
    try:
        response = model.generate_content(prompt)
        raw_text = response.text.strip()
        # Extract JSON from response (Gemini may wrap in markdown)
        json_match = re.search(r'\{.*\}', raw_text, re.DOTALL)
        if json_match:
            enrichment = json.loads(json_match.group())
        else:
            enrichment = json.loads(raw_text)
        return enrichment
    except (json.JSONDecodeError, Exception) as e:
        print(f"  WARNING: Gemini parse error for '{product.get('product_name', '?')}': {e}")
        return MOCK_ENRICHMENTS["default"]


def enrich_product_mock(product: dict) -> dict:
    """Return mock enrichment when Gemini is unavailable."""
    name = product.get("product_name", "").lower()
    if "shoe" in name or "trainer" in name or "boot" in name:
        return {
            "category_tags": ["footwear", "athletic", "casual", "comfort", "lifestyle"],
            "sentiment_score": 0.82,
            "search_embedding_hint": "comfortable athletic footwear for everyday casual and sport use"
        }
    elif "jacket" in name or "coat" in name or "hoodie" in name:
        return {
            "category_tags": ["outerwear", "fashion", "warm", "seasonal", "casual"],
            "sentiment_score": 0.78,
            "search_embedding_hint": "warm stylish outerwear jacket suitable for autumn winter weather"
        }
    else:
        return MOCK_ENRICHMENTS["default"]


def enrich_product_catalogue(input_path: str, output_path: str, use_gemini: bool = True):
    with open(input_path, "r") as f:
        products = json.load(f)

    model = None
    if use_gemini and GEMINI_AVAILABLE:
        try:
            model = configure_gemini()
            print(f"Gemini model configured. Enriching {len(products)} products...")
        except ValueError as e:
            print(f"Gemini unavailable: {e}. Falling back to mock mode.")
            model = None
    else:
        print(f"Mock mode: Enriching {len(products)} products with mock data...")

    enriched = []
    for i, product in enumerate(products, 1):
        print(f"  [{i}/{len(products)}] {product.get('product_name', '?')}")
        if model:
            enrichment = enrich_product_gemini(model, product)
            time.sleep(0.5)  # Rate limiting
        else:
            enrichment = enrich_product_mock(product)

        enriched.append({
            **product,
            "category_tags":        enrichment.get("category_tags", []),
            "sentiment_score":       enrichment.get("sentiment_score", 0.0),
            "search_embedding_hint": enrichment.get("search_embedding_hint", ""),
            "gemini_enriched":       model is not None,
        })

    with open(output_path, "w") as f:
        json.dump(enriched, f, indent=2)
    print(f"\nEnriched {len(enriched)} products saved to {output_path}")


def main():
    parser = argparse.ArgumentParser(description="Enrich product catalogue with Gemini AI")
    parser.add_argument("--input",  default="sample_data/products.json",    help="Input products JSON")
    parser.add_argument("--output", default="enriched_products.json",        help="Output enriched JSON")
    parser.add_argument("--mock",   action="store_true",                      help="Force mock mode (no API calls)")
    args = parser.parse_args()

    if not Path(args.input).exists():
        # Generate sample data if not present
        print(f"Input file {args.input} not found. Generating sample products...")
        Path("sample_data").mkdir(exist_ok=True)
        sample_products = [
            {"product_id": f"P{i:04d}", "product_name": name, "description": desc, "reviews": reviews}
            for i, (name, desc, reviews) in enumerate([
                ("Nike Air Max 90", "Classic athletic trainer with visible Air cushioning.",
                 ["Great comfort", "Runs slightly large", "Iconic design, worth every penny"]),
                ("Patagonia Down Jacket", "Lightweight warmth for outdoor adventures.",
                 ["Incredibly warm for its weight", "Packs down small", "Excellent quality"]),
                ("Levi's 501 Jeans", "Original straight-leg denim jeans.",
                 ["Classic fit", "Durable fabric", "True to size"]),
                ("Sony WH-1000XM5 Headphones", "Industry-leading noise cancelling wireless headphones.",
                 ["Best noise cancelling available", "Amazing sound quality", "Comfortable for long sessions"]),
                ("The North Face Backpack 30L", "Versatile daypack for hiking and commuting.",
                 ["Lots of compartments", "Comfortable straps", "Good waterproofing"])
            ], start=1)
        ]
        with open(args.input, "w") as f:
            json.dump(sample_products, f, indent=2)
        print(f"Generated {len(sample_products)} sample products.")

    enrich_product_catalogue(
        input_path=args.input,
        output_path=args.output,
        use_gemini=not args.mock
    )


if __name__ == "__main__":
    main()
