CREATE TABLE [dbo].[DimDate] (

	[date_key] int NULL, 
	[full_date] date NULL, 
	[year_number] int NULL, 
	[month_number] int NULL, 
	[month_name] varchar(20) NULL, 
	[quarter_number] int NULL, 
	[day_number] int NULL, 
	[day_name] varchar(20) NULL
);