CREATE TABLE [dbo].[FactSales] (

	[sale_id] bigint NULL, 
	[order_id] bigint NULL, 
	[customer_key] bigint NULL, 
	[product_key] bigint NULL, 
	[date_key] int NULL, 
	[quantity] int NULL, 
	[unit_price] decimal(12,2) NULL, 
	[revenue] decimal(18,2) NULL, 
	[status] varchar(30) NULL
);