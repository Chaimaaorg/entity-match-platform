"""
Web scraping module for entity data enrichment.
Supports multiple data sources and search strategies.
"""

import pandas as pd
import requests
from bs4 import BeautifulSoup
from difflib import get_close_matches
from typing import Optional, Dict, Any, List

class EntityEnricher:
    """Generic entity enrichment from web sources."""
    
    def __init__(self, base_url: str, search_params_mapping: Dict[str, str]):
        """
        Initialize enricher with configurable parameters.
        
        Args:
            base_url: Base URL for the data source
            search_params_mapping: Mapping of search types to URL parameters
        """
        self.base_url = base_url
        self.search_params = search_params_mapping
    
    def scrape_entities_from_html(self, html: str) -> List[Dict[str, Any]]:
        """
        Extract entity information from HTML response.
        Override this method for specific data sources.
        
        Args:
            html: HTML content to parse
            
        Returns:
            List of entity dictionaries
        """
        soup = BeautifulSoup(html, "html.parser")
        entities = []
        
        # Generic extraction - customize based on your target website
        for card in soup.select('div.entity-card'):
            entity = {}
            
            # Extract basic information
            name_tag = card.select_one('h3.entity-name a')
            entity['name'] = name_tag.get_text(strip=True) if name_tag else None
            
            legal_tag = card.select_one('span.legal-info')
            entity['legal_form'] = legal_tag.get_text(strip=True) if legal_tag else None
            
            activity_tag = card.select_one('div.activity')
            entity['activity'] = activity_tag.get_text(strip=True) if activity_tag else None
            
            # Extract structured fields
            for item in card.select('ul.entity-details li'):
                label = item.select_one('span.label')
                value = item.select_one('div.value')
                if label and value:
                    key = label.get_text(strip=True).replace(':', '').lower()
                    entity[key] = value.get_text(strip=True)
            
            # Extract address
            address_tag = card.select_one('div.address')
            if address_tag:
                entity['address'] = address_tag.get_text(strip=True)
            
            entities.append(entity)
        
        return entities
    
    def search_entity(self, query: str, search_type: str = "name") -> Optional[Dict[str, Any]]:
        """
        Search for entity by different identifiers.
        
        Args:
            query: Search query
            search_type: Type of search (name, registration_id, tax_id, etc.)
            
        Returns:
            Best matching entity or None
        """
        params = {
            'q': query,
            'type': self.search_params.get(search_type, "")
        }
        
        try:
            response = requests.get(self.base_url, params=params, timeout=10)
            response.raise_for_status()
        except Exception as e:
            print(f"Error searching for {query}: {e}")
            return None
        
        entities = self.scrape_entities_from_html(response.text)
        if not entities:
            return None
        
        # If searching by name, find closest match
        if search_type == "name":
            names = [e['name'] for e in entities if e.get('name')]
            closest_name = get_close_matches(query, names, n=1, cutoff=0.5)
            if closest_name:
                for entity in entities:
                    if entity.get('name') == closest_name[0]:
                        return entity
        
        # For exact identifier searches, return first result
        return entities[0]
    
    def enrich_dataframe(self, df: pd.DataFrame, 
                        id_col: str = 'entity_id',
                        name_col: str = 'name',
                        identifier_cols: Dict[str, str] = None) -> pd.DataFrame:
        """
        Enrich a dataframe with external data.
        
        Args:
            df: Input dataframe
            id_col: Column containing entity ID
            name_col: Column containing entity name
            identifier_cols: Mapping of column names to search types
                           e.g., {'tax_id': 'tax_id', 'reg_number': 'registration_id'}
        
        Returns:
            Enriched dataframe
        """
        if identifier_cols is None:
            identifier_cols = {}
        
        enriched_rows = []
        
        for idx, row in df.iterrows():
            # Determine best search strategy
            query = None
            search_type = "name"
            
            # Try identifier columns first (more precise)
            for col, search_key in identifier_cols.items():
                if pd.notna(row.get(col)) and row.get(col) != '':
                    query = str(row[col])
                    search_type = search_key
                    break
            
            # Fallback to name search
            if not query and pd.notna(row.get(name_col)) and row.get(name_col) != '':
                query = row[name_col]
                search_type = "name"
            
            # Base enriched data with original values
            enriched_data = {
                id_col: row.get(id_col),
                name_col: row.get(name_col)
            }
            
            # Add original identifier columns
            for col in identifier_cols.keys():
                enriched_data[col] = row.get(col)
            
            # Fetch enrichment data
            if query:
                entity_info = self.search_entity(query, search_type=search_type)
                if entity_info:
                    enriched_data.update({
                        'enriched_legal_form': entity_info.get('legal_form'),
                        'enriched_activity': entity_info.get('activity'),
                        'enriched_tax_id': entity_info.get('tax_id'),
                        'enriched_creation_date': entity_info.get('creation_date'),
                        'enriched_status': entity_info.get('status'),
                        'enriched_address': entity_info.get('address'),
                        # Update identifier if found and missing
                        **{col: entity_info.get(search_key, row.get(col)) 
                           for col, search_key in identifier_cols.items()}
                    })
            
            enriched_rows.append(enriched_data)
        
        return pd.DataFrame(enriched_rows)


# Example usage configuration
def create_morocco_enricher():
    """Create enricher for Moroccan business registry (example)."""
    return EntityEnricher(
        base_url="https://example-business-registry.com/search",
        search_params_mapping={
            "tax_id": "tax_id",
            "registration_id": "rc",
            "name": ""
        }
    )


def create_generic_enricher(base_url: str):
    """Create generic enricher with basic configuration."""
    return EntityEnricher(
        base_url=base_url,
        search_params_mapping={
            "tax_id": "tax",
            "registration_id": "reg",
            "name": "name"
        }
    )