SHOW CREATE TABLE Fact_StockPrices;

CONSTRAINT `fact_stockprices_ibfk_4`
FOREIGN KEY (`metric_group_id`)
REFERENCES `Dim_MetricGroup` (`metric_group_id`)

ALTER TABLE Fact_StockPrices
DROP FOREIGN KEY fact_stockprices_ibfk_4;
