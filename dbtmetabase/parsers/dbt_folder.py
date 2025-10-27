import re
from pathlib import Path
from typing import List, Mapping, MutableMapping, Optional, Tuple

import yaml

from ..logger.logging import logger
from ..models.metabase import (
    METABASE_COLUMN_META_FIELDS,
    METABASE_MODEL_DEFAULT_SCHEMA,
    METABASE_MODEL_META_FIELDS,
    MetabaseColumn,
    MetabaseModel,
    ModelType,
)
from .dbt import DbtReader


class DbtFolderReader(DbtReader):
    """
    Reader for dbt project configuration.
    """

    def read_models(self, include_tags: bool=True, docs_url: Optional[str]=None
        ) ->Tuple[List[MetabaseModel], MutableMapping]:
        """Reads dbt models in Metabase-friendly format.

        Keyword Arguments:
            include_tags {bool} -- Append dbt model tags to dbt model descriptions. (default: {True})
            docs_url {Optional[str]} -- Append dbt docs url to dbt model description

        Returns:
            list -- List of dbt models in Metabase-friendly format.
        """
        metabase_models: List[MetabaseModel] = []
        model_mapping: MutableMapping = {}
    
        # Read regular models (nodes)
        for model_name, model_data in self.manifest.get("nodes", {}).items():
            if model_data.get("resource_type") in ["model", "seed", "snapshot"]:
                schema = model_data.get("schema", METABASE_MODEL_DEFAULT_SCHEMA)
            
                metabase_model = self._read_model(
                    model=model_data,
                    schema=schema,
                    model_type=ModelType.nodes,
                    include_tags=include_tags
                )
            
                # Add docs URL to description if provided
                if docs_url and metabase_model.description:
                    metabase_model.description += f"\n\n[View in dbt docs]({docs_url})"
                elif docs_url:
                    metabase_model.description = f"[View in dbt docs]({docs_url})"
            
                metabase_models.append(metabase_model)
                model_mapping[model_name] = metabase_model
    
        # Read sources
        for source_name, source_data in self.manifest.get("sources", {}).items():
            for table_name, table_data in source_data.get("tables", {}).items():
                schema = source_data.get("schema", METABASE_MODEL_DEFAULT_SCHEMA)
            
                metabase_model = self._read_model(
                    model=table_data,
                    schema=schema,
                    source=source_data.get("name"),
                    model_type=ModelType.sources,
                    include_tags=include_tags
                )
            
                # Add docs URL to description if provided
                if docs_url and metabase_model.description:
                    metabase_model.description += f"\n\n[View in dbt docs]({docs_url})"
                elif docs_url:
                    metabase_model.description = f"[View in dbt docs]({docs_url})"
            
                metabase_models.append(metabase_model)
                model_mapping[f"{source_name}.{table_name}"] = metabase_model
    
        return metabase_models, model_mapping

    def _read_model(
        self,
        model: dict,
        schema: str,
        source: Optional[str] = None,
        model_type: ModelType = ModelType.nodes,
        include_tags: bool = True,
    ) -> MetabaseModel:
        """Reads one dbt model in Metabase-friendly format.

        Arguments:
            model {dict} -- One dbt model to read.
            schema {str} -- Schema as passed doen from CLI args or parsed from `source`
            source {str, optional} -- Name of the source if source
            model_type {str} -- The type of the node which can be one of either nodes or sources
            include_tags: {bool} -- Flag to append tags to description of model

        Returns:
            dict -- One dbt model in Metabase-friendly format.
        """

        metabase_columns: List[MetabaseColumn] = []

        for column in model.get("columns", []):
            metabase_columns.append(self._read_column(column, schema))

        description = model.get("description", "")
        if include_tags:
            tags = model.get("tags", [])
            if tags:
                tags = ", ".join(tags)
                if description:
                    description += "\n\n"
                description += f"Tags: {tags}"

        # Resolved name is what the name will be in the database
        resolved_name = model.get("alias", model.get("identifier"))
        dbt_name = None
        if not resolved_name:
            resolved_name = model["name"]
        else:
            dbt_name = model["name"]

        return MetabaseModel(
            name=resolved_name,
            schema=schema,
            description=description,
            columns=metabase_columns,
            model_type=model_type,
            source=source,
            dbt_name=dbt_name,
            **self.read_meta_fields(model, METABASE_MODEL_META_FIELDS),
        )

    def _read_column(self, column: Mapping, schema: str) -> MetabaseColumn:
        """Reads one dbt column in Metabase-friendly format.

        Arguments:
            column {dict} -- One dbt column to read.
            schema {str} -- Schema as passed down from CLI args or parsed from `source`

        Returns:
            dict -- One dbt column in Metabase-friendly format.
        """

        column_name = column.get("name", "").upper().strip('"')
        column_description = column.get("description")

        metabase_column = MetabaseColumn(
            name=column_name,
            description=column_description,
            **self.read_meta_fields(column, METABASE_COLUMN_META_FIELDS),
        )

        fk_target_table = None
        fk_target_field = None

        for test in column.get("tests") or []:
            if isinstance(test, dict):
                if "relationships" in test:
                    relationships = test["relationships"]
                    fk_target_table = self.parse_ref(relationships["to"])
                    if not fk_target_table:
                        logger().warning(
                            "Could not resolve foreign key target table for column %s",
                            metabase_column.name,
                        )
                        continue
                    fk_target_field = relationships["field"]

        self.set_column_foreign_key(
            column=column,
            metabase_column=metabase_column,
            table=fk_target_table,
            field=fk_target_field,
            schema=schema,
        )

        return metabase_column

    @staticmethod
    def parse_ref(text: str) -> Optional[str]:
        """Parses dbt ref() or source() statement.

        Arguments:
            text {str} -- Full statement in dbt YAML.

        Returns:
            str -- Name of the reference.
        """

        # We are catching the rightmost argument of either source or ref which is ultimately the table name
        matches = re.findall(r"['\"]([\w\_\-\ ]+)['\"][ ]*\)$", text.strip())
        if matches:
            logger().debug("%s -> %s", text, matches[0])
            return matches[0]
        return None
