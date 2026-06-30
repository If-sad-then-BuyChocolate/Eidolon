using System;

namespace Eidolon.Core;

/// <summary>
/// Marks the property that maps to the table's primary key.
/// Required when the property name is not "Id" or does not end with "Id" unambiguously.
/// </summary>
[AttributeUsage(AttributeTargets.Property, AllowMultiple = false, Inherited = true)]
public sealed class PrimaryKeyAttribute : Attribute { }
