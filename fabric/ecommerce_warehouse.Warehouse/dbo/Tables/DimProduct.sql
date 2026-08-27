CREATE TABLE [dbo].[DimProduct] (

	[product_key] bigint NULL, 
	[product_id] bigint NULL, 
	[product_name] varchar(200) NULL, 
	[category] varchar(100) NULL, 
	[unit_price] decimal(12,2) NULL, 
	[stock_quantity] int NULL
);