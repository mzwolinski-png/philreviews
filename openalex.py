"""OpenAlex API key for the scripts that query api.openalex.org.

Requests without a key share a small daily allowance per address; a free
key raises it tenfold. The key is read from OPENALEX_API_KEY (.env).
"""
import os


def key_params():
    """{'api_key': ...} when a key is configured, otherwise {}."""
    key = os.getenv('OPENALEX_API_KEY', '').strip()
    return {'api_key': key} if key else {}
