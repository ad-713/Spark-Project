package fr.esilv.spark;

import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

public class AddressSchema {
    public static StructType getAddressSchema() {
        return DataTypes.createStructType(new StructField[]{
                DataTypes.createStructField("id", DataTypes.StringType, false),
                DataTypes.createStructField("id_fantoir", DataTypes.StringType, true),
                DataTypes.createStructField("numero", DataTypes.StringType, true),
                DataTypes.createStructField("rep", DataTypes.StringType, true),
                DataTypes.createStructField("nom_voie", DataTypes.StringType, true),
                DataTypes.createStructField("code_postal", DataTypes.StringType, true),
                DataTypes.createStructField("code_insee", DataTypes.StringType, true),
                DataTypes.createStructField("nom_commune", DataTypes.StringType, true),
                DataTypes.createStructField("code_insee_ancienne_commune", DataTypes.StringType, true),
                DataTypes.createStructField("nom_ancienne_commune", DataTypes.StringType, true),
                DataTypes.createStructField("x", DataTypes.DoubleType, true),
                DataTypes.createStructField("y", DataTypes.DoubleType, true),
                DataTypes.createStructField("lon", DataTypes.DoubleType, true),
                DataTypes.createStructField("lat", DataTypes.DoubleType, true),
                DataTypes.createStructField("type_position", DataTypes.StringType, true),
                DataTypes.createStructField("alias", DataTypes.StringType, true),
                DataTypes.createStructField("nom_ld", DataTypes.StringType, true),
                DataTypes.createStructField("libelle_acheminement", DataTypes.StringType, true),
                DataTypes.createStructField("nom_afnor", DataTypes.StringType, true),
                DataTypes.createStructField("source_position", DataTypes.StringType, true),
                DataTypes.createStructField("source_nom_voie", DataTypes.StringType, true),
                DataTypes.createStructField("certification_commune", DataTypes.StringType, true),
                DataTypes.createStructField("cad_parcelles", DataTypes.StringType, true)
        });
    }
}
